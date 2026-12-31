package sdk_test

import (
	"io"
	"net/http"
	"testing"

	"github.com/savana-id/kontiner/sdk"
)

func TestBoxLimitsAPI(t *testing.T) {
	c, _ := scripted(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/boxes/shop/limits" {
			t.Error(r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		switch r.Method {
		case "GET":
			if len(body) != 0 {
				t.Error(string(body))
			}
		case "PATCH":
			if string(body) != `{"cpu":"2","storage":""}` {
				t.Error(string(body))
			}
		default:
			t.Error(r.Method)
		}
		io.WriteString(w, `{"cpu":"2","needed":{"memBytes":123},"volumes":{"data":456}}`)
	})
	cpu, clear := "2", ""
	if st, err := c.SetBoxLimits(t.Context(), "shop", sdk.BoxLimitsChange{CPU: &cpu, Storage: &clear}); err != nil || st.CPU != "2" {
		t.Fatal(st, err)
	}
	if st, err := c.GetBoxLimits(t.Context(), "shop"); err != nil || st.Needed.MemBytes != 123 || st.Volumes["data"] != 456 {
		t.Fatal(st, err)
	}
}
