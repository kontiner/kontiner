package agent

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/api"
)

// A sync must end long before the guard stops instances for want of contact.
func TestHungMasterHoldsNoSync(t *testing.T) {
	hang := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-hang }))
	defer srv.Close()
	defer close(hang)
	m := &Master{Server: srv.URL, Node: "w1", HTTP: srv.Client()}
	start := time.Now()
	errs := make(chan error, 3)
	go func() { errs <- m.ReportStatus(context.Background(), api.StatusReport{}) }()
	go func() { _, err := m.Assignments(context.Background()); errs <- err }()
	go func() { _, err := m.ReportInstances(context.Background(), api.InstanceReport{}); errs <- err }()
	for range 3 {
		if err := <-errs; err == nil {
			t.Error("a hung master answered")
		}
	}
	if d := time.Since(start); d > syncTimeout+2*time.Second {
		t.Errorf("it took %s", d)
	}
}
