package htpasswd

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
)

func TestHarborHtpasswdProvisionDoesNotLogPassword(t *testing.T) {
	var log bytes.Buffer
	logger := logrus.StandardLogger()
	old := logger.Out
	logger.SetOutput(&log)
	t.Cleanup(func() { logger.SetOutput(old) })
	path := filepath.Join(t.TempDir(), "htpasswd")
	if err := createHtpasswdFile(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(log.String(), "password=") {
		t.Fatal("generated password logged")
	}
}
