package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
)

func TestBoxLimitsAPI(t *testing.T) {
	e := newEnv(t)
	op := e.role("alice", ca.RoleOperator)
	const path = "/api/v1/boxes/web/limits"
	if code, out := e.do(op, "PATCH", path, map[string]string{"cpu": "1m", "memory": "1Gi"}); code != http.StatusOK || out["memory"] != "1Gi" {
		t.Fatalf("set: %d %v", code, out)
	}
	doc := strings.Replace(webManifest, "IMAGE", "1", 1)
	for _, query := range []string{"", "?dryRun=true", "?dryRun=true&preview=true"} {
		code, body := e.apply(op, doc, "", query)
		if code != http.StatusBadRequest || !strings.Contains(string(body), "the limit is 1m") {
			t.Errorf("apply%s over the limit: %d %s", query, code, body)
		}
	}
	// Only the CPU limit goes; the field that is absent stays.
	if code, out := e.do(op, "PATCH", path, map[string]string{"cpu": ""}); code != http.StatusOK || out["cpu"] != nil || out["memory"] != "1Gi" {
		t.Fatalf("remove one: %d %v", code, out)
	}
	if code, body := e.apply(op, doc, "", ""); code != http.StatusAccepted {
		t.Fatalf("apply: %d %s", code, body)
	}
	if code, out := e.do(op, "PATCH", path, map[string]string{"memory": "1Mi"}); code != http.StatusConflict {
		t.Errorf("below the need: %d %v", code, out)
	}
	if code, out := e.do(op, "PATCH", path, map[string]string{"memory": "lots"}); code != http.StatusBadRequest {
		t.Errorf("not a quantity: %d %v", code, out)
	}
	if code, out := e.do(op, "GET", "/api/v1/boxes/web", nil); code != http.StatusOK || out["limits"] == nil {
		t.Errorf("box status without limits: %d %v", code, out)
	}

	cert, key, err := e.m.CA.IssueClientFor("ci", ca.RoleDeployer, time.Hour, "web")
	if err != nil {
		t.Fatal(err)
	}
	ci := e.client(cert, key)
	if code, out := e.do(ci, "GET", path, nil); code != http.StatusOK || out["memory"] != "1Gi" {
		t.Errorf("deployer reads: %d %v", code, out)
	}
	if code, _ := e.do(ci, "PATCH", path, map[string]string{"memory": ""}); code != http.StatusForbidden {
		t.Errorf("deployer sets: %d", code)
	}
	if code, _ := e.do(ci, "GET", "/api/v1/boxes/other/limits", nil); code != http.StatusForbidden {
		t.Errorf("deployer reads another Box: %d", code)
	}
}

func TestNodeSelectorRefusalAPI(t *testing.T) {
	e := newEnv(t)
	e.join("w1")
	op := e.role("alice", ca.RoleOperator)
	doc := strings.Replace(strings.Replace(webManifest, "IMAGE", "1", 1), "  replicas: 2\n", "  replicas: 2\n  nodeSelector: {disk: ssd}\n", 1)
	for _, query := range []string{"", "?dryRun=true&preview=true"} {
		if code, body := e.apply(op, doc, "", query); code != http.StatusBadRequest || !strings.Contains(string(body), "no node has disk=ssd") {
			t.Errorf("apply%s: %d %s", query, code, body)
		}
	}
	if code, out := e.do(op, "PATCH", "/api/v1/nodes/w1/labels", NodeLabelsRequest{Set: map[string]string{"disk": "ssd"}}); code != http.StatusOK {
		t.Fatalf("label: %d %v", code, out)
	}
	if code, body := e.apply(op, doc, "", ""); code != http.StatusAccepted {
		t.Errorf("apply: %d %s", code, body)
	}
}
