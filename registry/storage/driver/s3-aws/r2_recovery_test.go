package s3

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awsS3 "github.com/aws/aws-sdk-go/service/s3"
)

const recoveryKey = "docker/registry/v2/repositories/library/test/_uploads/abc/data"

type durableFake struct {
	checkpoint []byte
	parts      map[int][]byte
	object     []byte
	active     bool
	chunkSize  int
	fail       string
	fired      bool
}

func fakeResponse(req *http.Request, code int, body string, headers http.Header) *http.Response {
	if headers == nil {
		headers = http.Header{}
	}
	return &http.Response{StatusCode: code, Header: headers, Body: io.NopCloser(strings.NewReader(body)), Request: req, ContentLength: int64(len(body))}
}
func (f *durableFake) RoundTrip(req *http.Request) (*http.Response, error) {
	q := req.URL.Query()
	id := q.Get("uploadId")
	checkpoint := strings.HasSuffix(req.URL.Path, ".r2checkpoint")
	event := ""
	switch {
	case checkpoint && req.Method == "PUT":
		event = "checkpoint-put"
	case checkpoint && req.Method == "GET":
		event = "checkpoint-get"
	case req.Method == "GET" && id != "":
		event = "parts-list"
	case req.Method == "HEAD":
		event = "object-head"
	case req.Method == "PUT" && id != "":
		event = "part" + q.Get("partNumber")
	case req.Method == "POST" && id != "":
		event = "complete"
	}
	if f.fail == event+"-before" && !f.fired {
		f.fired = true
		return nil, errors.New("injected failure before " + event)
	}
	var resp *http.Response
	switch {
	case checkpoint && req.Method == "PUT":
		b, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		f.checkpoint = bytes.Clone(b)
		resp = fakeResponse(req, 200, "", http.Header{"Etag": []string{"checkpoint"}})
	case checkpoint && req.Method == "GET":
		if f.checkpoint == nil {
			resp = fakeResponse(req, 404, "<Error><Code>NoSuchKey</Code></Error>", nil)
		} else {
			resp = fakeResponse(req, 200, string(f.checkpoint), nil)
		}
	case req.Method == "GET" && id != "":
		if !f.active {
			resp = fakeResponse(req, 404, "<Error><Code>NoSuchUpload</Code></Error>", nil)
			break
		}
		var keys []int
		for n := range f.parts {
			keys = append(keys, n)
		}
		sort.Ints(keys)
		body := ""
		for _, n := range keys {
			body += fmt.Sprintf("<Part><PartNumber>%d</PartNumber><ETag>part-%d</ETag><Size>%d</Size></Part>", n, n, len(f.parts[n]))
		}
		resp = fakeResponse(req, 200, "<ListPartsResult><IsTruncated>false</IsTruncated>"+body+"</ListPartsResult>", nil)
	case req.Method == "HEAD":
		if f.object == nil {
			resp = fakeResponse(req, 404, "", nil)
			break
		}
		resp = fakeResponse(req, 200, "", http.Header{"Content-Length": []string{strconv.Itoa(len(f.object))}})
		resp.ContentLength = int64(len(f.object))
	case req.Method == "PUT" && id != "":
		if !f.active {
			resp = fakeResponse(req, 404, "<Error><Code>NoSuchUpload</Code></Error>", nil)
			break
		}
		n, _ := strconv.Atoi(q.Get("partNumber"))
		var body []byte
		var err error
		if req.Body != nil {
			body, err = io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
		}
		f.parts[n] = bytes.Clone(body)
		resp = fakeResponse(req, 200, "", http.Header{"Etag": []string{fmt.Sprintf("part-%d", n)}})
	case req.Method == "POST" && id != "":
		if !f.active {
			resp = fakeResponse(req, 404, "<Error><Code>NoSuchUpload</Code></Error>", nil)
			break
		}
		var request struct {
			Parts []struct {
				Number int `xml:"PartNumber"`
			} `xml:"Part"`
		}
		if err := xml.NewDecoder(req.Body).Decode(&request); err != nil {
			return nil, err
		}
		if len(request.Parts) == 0 {
			return nil, errors.New("no parts")
		}
		var object []byte
		for i, p := range request.Parts {
			part, ok := f.parts[p.Number]
			if !ok {
				return nil, errors.New("missing part")
			}
			if i < len(request.Parts)-1 && len(part) != f.chunkSize {
				return nil, errors.New("unequal part")
			}
			object = append(object, part...)
		}
		f.object = object
		f.active = false
		resp = fakeResponse(req, 200, "<CompleteMultipartUploadResult><ETag>final</ETag></CompleteMultipartUploadResult>", nil)
	case req.Method == "DELETE" && id != "":
		f.active = false
		resp = fakeResponse(req, 204, "", nil)
	default:
		return nil, fmt.Errorf("unexpected fake S3 request: %s %s", req.Method, req.URL.Path)
	}
	if f.fail == event+"-after" && !f.fired {
		f.fired = true
		resp.Body.Close()
		return nil, errors.New("injected lost response after " + event)
	}
	return resp, nil
}
func recoveryFixture(t *testing.T) (*driver, *durableFake, []byte) {
	t.Helper()
	const mib = 1024 * 1024
	data := make([]byte, 12*mib)
	for i := range data {
		data[i] = byte((i*31 + i/7919) % 251)
	}
	f := &durableFake{active: true, chunkSize: 5 * mib, parts: map[int][]byte{1: bytes.Clone(data[:5*mib]), 2: bytes.Clone(data[5*mib : 10*mib])}}
	cfg := aws.NewConfig().WithRegion("auto").WithEndpoint("https://s3.test").WithS3ForcePathStyle(true).WithCredentials(credentials.NewStaticCredentials("key", "secret", "")).WithHTTPClient(&http.Client{Transport: f}).WithMaxRetries(0)
	d := &driver{S3: awsS3.New(session.Must(session.NewSession(cfg))), Bucket: "test", ChunkSize: 5 * mib, ObjectACL: "private", pool: &sync.Pool{New: func() any { return new(bytes.Buffer) }}}
	parts := []*awsS3.Part{{Size: aws.Int64(5 * mib), PartNumber: aws.Int64(1), ETag: aws.String("part-1")}, {Size: aws.Int64(5 * mib), PartNumber: aws.Int64(2), ETag: aws.String("part-2")}}
	w := d.newWriter(context.Background(), recoveryKey, "old", parts).(*writer)
	w.buf.Write(data[10*mib:])
	w.r2TailSize = 2 * mib
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return d, f, data
}
func TestR2CrashRecovery(t *testing.T) {
	const mib = 1024 * 1024
	for _, point := range []string{"checkpoint-put-before", "checkpoint-put-after", "part3-before", "part3-after", "complete-before", "complete-after"} {
		t.Run(point, func(t *testing.T) {
			d, f, initial := recoveryFixture(t)
			f.fail = point
			w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
			if err != nil {
				t.Fatal(err)
			}
			next := bytes.Repeat([]byte{143}, 4*mib)
			switch {
			case strings.HasPrefix(point, "checkpoint-put"):
				next = next[:mib]
				if _, err = w.Write(next); err != nil {
					t.Fatal(err)
				}
				err = w.Close()
			case strings.HasPrefix(point, "part"):
				_, err = w.Write(next)
			case strings.HasPrefix(point, "complete"):
				next = nil
				err = w.Commit(context.Background())
			}
			if err == nil || !f.fired {
				t.Fatalf("fault did not fail: %v", err)
			}
			if strings.HasPrefix(point, "complete") {
				var retryable interface{ RetryableUpload() bool }
				if !errors.As(err, &retryable) || !retryable.RetryableUpload() {
					t.Fatal("completion error does not preserve the upload")
				}
			}
			if !strings.HasPrefix(point, "checkpoint-put") {
				_ = w.Close() // handlers can close a writer after a failed request
			}
			reopened, err := d.Writer(context.Background(), "/"+recoveryKey, true)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			expected := append(bytes.Clone(initial), next...)
			offset := reopened.Size()
			if offset != int64(len(initial)) && offset != int64(len(expected)) {
				t.Fatalf("unexpected recovered offset %d", offset)
			}
			if offset < int64(len(expected)) {
				if _, err = reopened.Write(expected[offset:]); err != nil {
					t.Fatalf("replay: %v", err)
				}
			}
			if err = reopened.Commit(context.Background()); err != nil {
				t.Fatalf("commit: %v", err)
			}
			if !bytes.Equal(f.object, expected) {
				t.Fatal("committed bytes differ")
			}
		})
	}
}
func TestR2CheckpointReadFailures(t *testing.T) {
	for _, point := range []string{"checkpoint-get-before", "checkpoint-get-after", "parts-list-before", "parts-list-after"} {
		t.Run(point, func(t *testing.T) {
			d, f, initial := recoveryFixture(t)
			f.fail = point
			if _, err := d.Writer(context.Background(), "/"+recoveryKey, true); err == nil || !f.fired {
				t.Fatalf("fault did not fail: %v", err)
			}
			w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
			if err != nil {
				t.Fatal(err)
			}
			if w.Size() != int64(len(initial)) {
				t.Fatalf("offset %d", w.Size())
			}
			if err = w.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(f.object, initial) {
				t.Fatal("committed bytes differ")
			}
		})
	}
}

func TestR2CheckpointBoundaries(t *testing.T) {
	const mib = 1024 * 1024
	rng := rand.New(rand.NewSource(551))
	var cases []struct {
		chunk int
		sizes []int
	}
	for _, chunk := range []int{5 * mib, 8 * mib} {
		for _, sizes := range [][]int{{0}, {1, 1}, {chunk - 1, 1}, {chunk, 1}, {chunk + 1, 1}, {2*chunk - 1, 2}, {chunk, chunk, 1}} {
			cases = append(cases, struct {
				chunk int
				sizes []int
			}{chunk, sizes})
		}
		for i := 0; i < 8; i++ {
			cases = append(cases, struct {
				chunk int
				sizes []int
			}{chunk, []int{1 + rng.Intn(2*chunk), 1 + rng.Intn(2*chunk), 1 + rng.Intn(2*chunk)}})
		}
	}
	for i, tc := range cases {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			f := &durableFake{active: true, chunkSize: tc.chunk, parts: map[int][]byte{}}
			cfg := aws.NewConfig().WithRegion("auto").WithEndpoint("https://s3.test").WithS3ForcePathStyle(true).WithCredentials(credentials.NewStaticCredentials("key", "secret", "")).WithHTTPClient(&http.Client{Transport: f}).WithMaxRetries(0)
			d := &driver{S3: awsS3.New(session.Must(session.NewSession(cfg))), Bucket: "test", ChunkSize: tc.chunk, ObjectACL: "private", pool: &sync.Pool{New: func() any { return new(bytes.Buffer) }}}
			w := d.newWriter(context.Background(), recoveryKey, "old", nil)
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			var expected []byte
			for _, size := range tc.sizes {
				data := make([]byte, size)
				if _, err := rng.Read(data); err != nil {
					t.Fatal(err)
				}
				w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(data); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				expected = append(expected, data...)
				if w.Size() != int64(len(expected)) {
					t.Fatalf("offset %d, want %d", w.Size(), len(expected))
				}
			}
			w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
			if err != nil {
				t.Fatal(err)
			}
			if w.Size() != int64(len(expected)) {
				t.Fatalf("reopened offset %d, want %d", w.Size(), len(expected))
			}
			if err = w.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(f.object, expected) {
				t.Fatal("committed bytes differ")
			}
		})
	}
}

func TestR2CheckpointRejectsUnsafeState(t *testing.T) {
	for _, corrupt := range []string{"missing-checkpoint", "bad-checkpoint", "wrong-chunk", "missing-part"} {
		t.Run(corrupt, func(t *testing.T) {
			d, f, _ := recoveryFixture(t)
			switch corrupt {
			case "missing-checkpoint":
				f.checkpoint = nil
			case "bad-checkpoint":
				f.checkpoint = []byte("{")
			case "wrong-chunk":
				d.ChunkSize++
			case "missing-part":
				delete(f.parts, 1)
			}
			if _, err := d.Writer(context.Background(), "/"+recoveryKey, true); err == nil {
				t.Fatal("unsafe state was accepted")
			}
		})
	}
}

// A final PUT may carry bytes not yet in the checkpoint when S3 commits but
// the completion response is lost. Reopening must report the committed size.
func TestR2LostFinalResponseWithNewBytes(t *testing.T) {
	const mib = 1024 * 1024
	d, f, initial := recoveryFixture(t)
	f.fail = "complete-after"
	w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
	if err != nil {
		t.Fatal(err)
	}
	next := bytes.Repeat([]byte{17}, 4*mib)
	if _, err = w.Write(next); err != nil {
		t.Fatal(err)
	}
	if err = w.Commit(context.Background()); err == nil || !f.fired {
		t.Fatalf("lost response not simulated: %v", err)
	}
	_ = w.Close()
	w, err = d.Writer(context.Background(), "/"+recoveryKey, true)
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != int64(len(initial)+len(next)) {
		t.Fatalf("committed offset %d", w.Size())
	}
	if err = w.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(f.object, append(initial, next...)) {
		t.Fatal("committed data differs")
	}
}

type pagedR2 struct {
	count int
	pages int
}

func (f *pagedR2) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, ".r2checkpoint") && req.Method == "GET" {
		body := fmt.Sprintf(`{"version":1,"upload_id":"old","chunk_size":5242880,"full_parts":%d,"tail":"AQ=="}`, f.count)
		return fakeResponse(req, 200, body, nil), nil
	}
	if req.Method == "GET" && req.URL.Query().Get("uploadId") == "old" {
		f.pages++
		start, _ := strconv.Atoi(req.URL.Query().Get("part-number-marker"))
		end := min(start+1000, f.count)
		body := ""
		for n := start + 1; n <= end; n++ {
			body += fmt.Sprintf("<Part><PartNumber>%d</PartNumber><ETag>part-%d</ETag><Size>5242880</Size></Part>", n, n)
		}
		truncated := end < f.count
		return fakeResponse(req, 200, fmt.Sprintf("<ListPartsResult><IsTruncated>%t</IsTruncated><NextPartNumberMarker>%d</NextPartNumberMarker>%s</ListPartsResult>", truncated, end, body), nil), nil
	}
	return nil, fmt.Errorf("unexpected pagination request")
}
func TestR2CheckpointPartPagination(t *testing.T) {
	for _, n := range []int{1001, 10000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			f := &pagedR2{count: n}
			cfg := aws.NewConfig().WithRegion("auto").WithEndpoint("https://s3.test").WithS3ForcePathStyle(true).WithCredentials(credentials.NewStaticCredentials("key", "secret", "")).WithHTTPClient(&http.Client{Transport: f}).WithMaxRetries(0)
			d := &driver{S3: awsS3.New(session.Must(session.NewSession(cfg))), Bucket: "test", ChunkSize: 5 * 1024 * 1024, pool: &sync.Pool{New: func() any { return new(bytes.Buffer) }}}
			w, err := d.Writer(context.Background(), "/"+recoveryKey, true)
			if err != nil {
				t.Fatal(err)
			}
			if w.Size() != int64(n)*5*1024*1024+1 {
				t.Fatalf("size %d", w.Size())
			}
			if f.pages != (n+999)/1000 {
				t.Fatalf("pages %d", f.pages)
			}
		})
	}
}
