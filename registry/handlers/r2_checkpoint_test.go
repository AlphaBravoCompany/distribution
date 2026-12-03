package handlers

import (
	"errors"
	"github.com/distribution/distribution/v3"
	"testing"
)

type failingUploadClose struct{ distribution.BlobWriter }

var checkpointCloseError = errors.New("checkpoint failed")

func (*failingUploadClose) Close() error { return checkpointCloseError }

func TestBlobUploadResponseRejectsCheckpointFailure(t *testing.T) {
	h := &blobUploadHandler{Upload: &failingUploadClose{}}
	if err := h.blobUploadResponse(nil, nil); !errors.Is(err, checkpointCloseError) {
		t.Fatalf("expected checkpoint error, got %v", err)
	}
}
