package s3

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/sirupsen/logrus"
)

func TestHarborS3V2SignatureNotLogged(t *testing.T) {
	var output bytes.Buffer
	logger := logrus.StandardLogger()
	oldOut, oldLevel := logger.Out, logger.Level
	logger.SetOutput(&output)
	logger.SetLevel(logrus.DebugLevel)
	t.Cleanup(func() { logger.SetOutput(oldOut); logger.SetLevel(oldLevel) })
	req, err := http.NewRequest("GET", "https://example.invalid/synthetic-path", nil)
	if err != nil {
		t.Fatal(err)
	}
	s := signer{Request: req, Time: time.Now(), Credentials: credentials.NewStaticCredentials("synthetic-key", "synthetic-secret", "synthetic-token")}
	if err := s.Sign(); err != nil {
		t.Fatal(err)
	}
	if req.Header.Get("Authorization") == "" {
		t.Fatal("request not signed")
	}
	for _, secret := range []string{s.signature, s.stringToSign, "synthetic-token"} {
		if strings.Contains(output.String(), secret) {
			t.Fatal("signature data leaked")
		}
	}
}
