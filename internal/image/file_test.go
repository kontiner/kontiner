package image

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

func tarOf(t *testing.T, files ...string) []byte {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for i := 0; i < len(files); i += 2 {
		if err := w.WriteHeader(&tar.Header{Name: files[i], Mode: 0o644, Size: int64(len(files[i+1])), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(files[i+1]))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestReadFile(t *testing.T) {
	broken := false
	r := newTestRegistry(t, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if !broken || req.Method != http.MethodGet || !strings.Contains(req.URL.Path, "/blobs/") {
				h.ServeHTTP(w, req)
				return
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			b := rec.Body.Bytes()
			if b[0] == 0x1f { // a layer, not the config: the end of its gzip
				b[len(b)-1] ^= 1
			}
			w.Header().Set("Content-Length", rec.Header().Get("Content-Length"))
			_, _ = w.Write(b)
		})
	})
	dig := r.push("app:v1.0.0", r.image("linux", "amd64", tarOf(t, "box.yaml", "old"), tarOf(t, "other", "x", "./box.yaml", "new"), tarOf(t, "last", "y")))
	plat := Platform{OS: "linux", Arch: "amd64"}
	pinned, err := ParseReference(r.host + "/app@" + dig.String())
	if err != nil {
		t.Fatal(err)
	}
	read := func(file string, limit int64) (string, error) {
		b, err := r.client().ReadFile(context.Background(), pinned, plat, file, limit)
		return string(b), err
	}
	if b, err := read("/box.yaml", 3); err != nil || b != "new" {
		t.Errorf("got %q, %v", b, err)
	}
	if b, err := read("/box.yaml", 2); err == nil {
		t.Errorf("too large: got %q", b)
	}
	if b, err := read("/missing", 9); err == nil || !strings.Contains(err.Error(), "no file /missing") {
		t.Errorf("missing: got %q, %v", b, err)
	}
	if tags, err := r.client().Tags(context.Background(), r.host+"/app"); err != nil || !slices.Equal(tags, []string{"v1.0.0"}) {
		t.Errorf("tags: %v, %v", tags, err)
	}
	broken = true
	if b, err := read("/box.yaml", 3); err == nil {
		t.Errorf("changed on the way: got %q", b)
	}
}
