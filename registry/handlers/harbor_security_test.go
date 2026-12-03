package handlers

import (
	"bytes"
	"expvar"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/distribution/distribution/v3/configuration"
	"github.com/distribution/distribution/v3/internal/dcontext"
	"github.com/sirupsen/logrus"
)

func TestHarborDiagnosticsDoNotExposeSecrets(t *testing.T) {
	const yaml = `version: 0.1
storage:
  s3:
    accesskey: synthetic-access-secret
    secretkey: synthetic-storage-secret
    region: auto
    bucket: test
redis:
  addr: 127.0.0.1:6379
  password: synthetic-redis-secret
http:
  secret: synthetic-http-secret
notifications:
  endpoints:
  - name: security-test
    url: https://synthetic-user:synthetic-url-secret@example.invalid/hook?token=synthetic-query-secret
    timeout: 1s
    headers:
      Authorization: [synthetic-notification-secret]
      X-Custom: [synthetic-custom-secret]
`
	cfg, err := configuration.Parse(strings.NewReader(yaml))
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	logger := logrus.StandardLogger()
	old := logger.Out
	logger.SetOutput(&log)
	t.Cleanup(func() { logger.SetOutput(old) })
	app := &App{Context: dcontext.Background()}
	app.configureEvents(cfg)
	app.configureRedis(cfg)
	t.Cleanup(func() { _ = app.redis.Close() })
	w := httptest.NewRecorder()
	expvar.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/debug/vars", nil))
	if w.Code != 200 {
		t.Fatalf("debug response: %d", w.Code)
	}
	for _, secret := range []string{"synthetic-access-secret", "synthetic-storage-secret", "synthetic-redis-secret", "synthetic-http-secret", "synthetic-user", "synthetic-url-secret", "synthetic-query-secret", "synthetic-notification-secret", "synthetic-custom-secret"} {
		if strings.Contains(w.Body.String(), secret) || strings.Contains(log.String(), secret) {
			t.Errorf("secret leaked in diagnostics: %s", secret)
		}
	}
	if !strings.Contains(w.Body.String(), "security-test") || !strings.Contains(w.Body.String(), "Active") {
		t.Fatal("safe diagnostics missing")
	}
}
