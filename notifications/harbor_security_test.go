package notifications

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHarborNotificationDeliveryAndSafeErrors(t *testing.T) {
	received := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header.Get("Authorization") == "synthetic-header-secret" && r.URL.Query().Get("token") == "synthetic-query-secret"
		w.WriteHeader(http.StatusNoContent)
	}))
	url := server.URL + "/?token=synthetic-query-secret"
	sink := newHTTPSink(url, time.Second, http.Header{"Authorization": {"synthetic-header-secret"}}, nil)
	if err := sink.Write(Event{}); err != nil {
		t.Fatal(err)
	}
	if !<-received {
		t.Fatal("notification did not retain its credentials")
	}
	server.Close()
	err := sink.Write(Event{})
	if err == nil {
		t.Fatal("expected delivery failure")
	}
	if strings.Contains(err.Error(), "synthetic-query-secret") || strings.Contains(sink.String(), "synthetic-query-secret") {
		t.Fatal("notification URL leaked in failure")
	}
}
