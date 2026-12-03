package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/service/s3"
	storagedriver "github.com/distribution/distribution/v3/registry/storage/driver"
)

// R2 requires uniform non-final multipart parts. Never flush an unfinished
// upload tail as a part; checkpoint it atomically under the upload directory.
// Full parts beyond the checkpoint are unacknowledged and must be ignored.
type r2Checkpoint struct {
	Version   int    `json:"version"`
	UploadID  string `json:"upload_id"`
	ChunkSize int    `json:"chunk_size"`
	FullParts int    `json:"full_parts"`
	Tail      []byte `json:"tail"`
}

func isR2UploadKey(key string) bool {
	return strings.Contains(key, "/_uploads/") && strings.HasSuffix(key, "/data")
}
func r2CheckpointKey(key string) string { return key + ".r2checkpoint" }

func (w *writer) saveR2Checkpoint() error {
	if w.buf.Len() >= w.driver.ChunkSize {
		return errors.New("R2 checkpoint contains a full chunk")
	}
	for i, p := range w.parts {
		if p.PartNumber == nil || *p.PartNumber != int64(i+1) || p.Size == nil || *p.Size != int64(w.driver.ChunkSize) || p.ETag == nil {
			return errors.New("R2 checkpoint has invalid full parts")
		}
	}
	cp := r2Checkpoint{Version: 1, UploadID: w.uploadID, ChunkSize: w.driver.ChunkSize, FullParts: len(w.parts), Tail: w.buf.Bytes()}
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	_, err = w.driver.S3.PutObjectWithContext(w.ctx, &s3.PutObjectInput{
		Bucket: aws.String(w.driver.Bucket), Key: aws.String(r2CheckpointKey(w.key)),
		Body: bytes.NewReader(data), ContentType: w.driver.getContentType(), ACL: w.driver.getACL(),
		ServerSideEncryption: w.driver.getEncryptionMode(), SSEKMSKeyId: w.driver.getSSEKMSKeyID(), StorageClass: w.driver.getStorageClass(),
	})
	return err
}

func noSuchUpload(err error) bool {
	var a awserr.Error
	return errors.As(err, &a) && a.Code() == s3.ErrCodeNoSuchUpload
}

func (d *driver) resumeR2Upload(ctx context.Context, key string) (storagedriver.FileWriter, error) {
	resp, err := d.S3.GetObjectWithContext(ctx, &s3.GetObjectInput{Bucket: aws.String(d.Bucket), Key: aws.String(r2CheckpointKey(key))})
	if err != nil {
		return nil, fmt.Errorf("R2 upload checkpoint unavailable; restart this upload: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(d.ChunkSize)*2+4096))
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil {
		return nil, errors.Join(readErr, closeErr)
	}
	var cp r2Checkpoint
	if err := json.Unmarshal(data, &cp); err != nil {
		return nil, fmt.Errorf("invalid R2 upload checkpoint: %w", err)
	}
	if cp.Version != 1 || cp.UploadID == "" || cp.ChunkSize != d.ChunkSize || cp.FullParts < 0 || cp.FullParts > 10000 || len(cp.Tail) >= d.ChunkSize {
		return nil, errors.New("invalid or incompatible R2 upload checkpoint; restart this upload")
	}
	input := &s3.ListPartsInput{Bucket: aws.String(d.Bucket), Key: aws.String(key), UploadId: aws.String(cp.UploadID)}
	var parts []*s3.Part
	for {
		list, err := d.S3.ListPartsWithContext(ctx, input)
		if noSuchUpload(err) {
			// Completion may have succeeded before its response was lost. The
			// upload key is unique to this upload; revalidate the object's digest
			// in the normal blob Commit path before publishing it.
			head, headErr := d.S3.HeadObjectWithContext(ctx, &s3.HeadObjectInput{Bucket: aws.String(d.Bucket), Key: aws.String(key)})
			if headErr != nil {
				return nil, fmt.Errorf("R2 multipart upload is gone; restart this upload: %w", headErr)
			}
			minimum := int64(cp.FullParts)*int64(cp.ChunkSize) + int64(len(cp.Tail))
			if head.ContentLength == nil || *head.ContentLength < minimum {
				return nil, errors.New("R2 committed upload is shorter than its checkpoint")
			}
			w := d.newWriter(ctx, key, cp.UploadID, nil).(*writer)
			w.size = *head.ContentLength
			w.r2Completed = true
			w.r2Dirty = false
			return w, nil
		}
		if err != nil {
			return nil, err
		}
		parts = append(parts, list.Parts...)
		if !aws.BoolValue(list.IsTruncated) {
			break
		}
		if list.NextPartNumberMarker == nil {
			return nil, errors.New("R2 parts pagination missing marker")
		}
		input.PartNumberMarker = list.NextPartNumberMarker
	}
	sort.Slice(parts, func(i, j int) bool { return aws.Int64Value(parts[i].PartNumber) < aws.Int64Value(parts[j].PartNumber) })
	if len(parts) < cp.FullParts {
		return nil, errors.New("R2 upload is missing checkpointed parts; restart this upload")
	}
	parts = parts[:cp.FullParts]
	for i, p := range parts {
		if aws.Int64Value(p.PartNumber) != int64(i+1) || aws.Int64Value(p.Size) != int64(cp.ChunkSize) || p.ETag == nil {
			return nil, errors.New("R2 upload checkpoint does not match its parts; restart this upload")
		}
	}
	w := d.newWriter(ctx, key, cp.UploadID, parts).(*writer)
	if _, err := w.buf.Write(cp.Tail); err != nil {
		return nil, err
	}
	w.r2TailSize = len(cp.Tail)
	w.r2Dirty = false
	return w, nil
}

type r2RetryableError struct{ error }

func (e r2RetryableError) Unwrap() error         { return e.error }
func (e r2RetryableError) RetryableUpload() bool { return true }

func (w *writer) commitR2(ctx context.Context) error {
	if w.r2Failed != nil {
		return r2RetryableError{w.r2Failed}
	}
	if w.r2Completed {
		w.committed = true
		return nil
	}
	if err := w.flush(); err != nil {
		return r2RetryableError{err}
	}
	parts := make(completedParts, len(w.parts))
	for i, p := range w.parts {
		parts[i] = &s3.CompletedPart{ETag: p.ETag, PartNumber: p.PartNumber}
	}
	if len(parts) == 0 {
		r, err := w.driver.S3.UploadPartWithContext(ctx, &s3.UploadPartInput{Bucket: aws.String(w.driver.Bucket), Key: aws.String(w.key), PartNumber: aws.Int64(1), UploadId: aws.String(w.uploadID), Body: bytes.NewReader(nil)})
		if err != nil {
			w.r2Failed = err
			return r2RetryableError{err}
		}
		parts = append(parts, &s3.CompletedPart{ETag: r.ETag, PartNumber: aws.Int64(1)})
	}
	sort.Sort(parts)
	_, err := w.driver.S3.CompleteMultipartUploadWithContext(ctx, &s3.CompleteMultipartUploadInput{Bucket: aws.String(w.driver.Bucket), Key: aws.String(w.key), UploadId: aws.String(w.uploadID), MultipartUpload: &s3.CompletedMultipartUpload{Parts: parts}})
	if err != nil {
		w.r2Failed = err
		return r2RetryableError{err}
	}
	w.committed = true
	return nil
}
