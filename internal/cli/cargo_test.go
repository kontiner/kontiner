package cli

import (
	"archive/tar"
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	noimage "github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/sdk"
)

// cargoBox is box.yaml of Kontiner Cargo, without what does not matter here.
const cargoBox = `# The system Box of Kontiner Cargo.
apiVersion: kontiner.io/v1alpha1
kind: Box
metadata:
  name: plugin-kontiner-cargo
spec:
  members:
    - {kind: Volume, name: kontiner-cargo-data, size: 10Gi}
    - {kind: Workload, name: postgres}
    - {kind: Workload, name: cargo}
    - {kind: Service, name: cargo}
    - {kind: Ingress, name: cargo}
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata:
  name: cargo
spec:
  image: registry.example.com/kontiner-cargo:1@sha256:0000000000000000000000000000000000000000000000000000000000000000 # CHANGE
  replicas: 1
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits: {cpu: "1", memory: 1Gi}
  env:
    - {name: RELEASE, value: VERSION}
  secrets:
    - {ref: settings, mountPath: /run/secrets/settings}
    - {ref: kontiner, mountPath: /run/secrets/kontiner}
  readiness: {path: /readyz, port: 8080}
---
apiVersion: kontiner.io/v1alpha1
kind: Service
metadata:
  name: cargo
spec: {workload: cargo, protocol: http, port: 80, targetPort: 8080}
---
apiVersion: kontiner.io/v1alpha1
kind: Ingress
metadata:
  name: cargo
spec:
  host: cargo.example.com # CHANGE
  path: /
  service: cargo
  tlsRef: cargo-tls
---
apiVersion: kontiner.io/v1alpha1
kind: Workload
metadata:
  name: postgres
spec:
  image: docker.io/library/postgres:17-alpine@sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67
  replicas: 1
  resources:
    requests: {cpu: 100m, memory: 512Mi}
    limits: {cpu: "1", memory: 512Mi}
  volumes:
    - {name: kontiner-cargo-data, mountPath: /var/lib/postgresql/data}
  secrets:
    - {ref: database, mountPath: /run/secrets/credentials}
  readiness: {path: /, port: 8081}
`

const cargoToken = "dummy-token-of-github"

type cargoEnv struct {
	*portalEnv
	repository string // of the image, with releases
	settings   string
	token      string
	client     *http.Client
}

func startCargo(t *testing.T) *cargoEnv {
	t.Helper()
	e := &cargoEnv{portalEnv: startPortal(t), settings: t.TempDir(), token: filepath.Join(t.TempDir(), "token")}
	h := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, _ := r.BasicAuth(); user != "siti" || password != cargoToken {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	e.client = srv.Client()
	cargoTransport = e.client.Transport
	t.Cleanup(func() { cargoTransport = nil })
	e.repository = strings.TrimPrefix(srv.URL, "https://") + "/team/cargo"
	e.write(e.token, cargoToken+"\n")
	e.write(filepath.Join(e.settings, "KONTINER_CARGO_APPS_DOMAIN"), "apps.example.com\n")
	return e
}

func (e *cargoEnv) write(path, content string) {
	e.t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		e.t.Fatal(err)
	}
}

func (e *cargoEnv) file(name string) string {
	e.t.Helper()
	b, err := os.ReadFile(filepath.Join(e.settings, name))
	if err != nil {
		e.t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

// push makes a release for two platforms, and returns its image.
func (e *cargoEnv) push(tag, box string) string {
	e.t.Helper()
	fail := func(err error) {
		e.t.Helper()
		if err != nil {
			e.t.Fatal(err)
		}
	}
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	fail(w.WriteHeader(&tar.Header{Name: "box.yaml", Mode: 0o644, Size: int64(len(box)), Typeflag: tar.TypeReg}))
	_, err := w.Write([]byte(box))
	fail(err)
	fail(w.Close())
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(b.Bytes())), nil })
	fail(err)
	idx := v1.ImageIndex(noimage.Index)
	for _, arch := range []string{"arm64", "amd64"} {
		img, err := mutate.ConfigFile(noimage.Image, &v1.ConfigFile{OS: "linux", Architecture: arch})
		fail(err)
		img, err = mutate.AppendLayers(img, layer)
		fail(err)
		idx = mutate.AppendManifests(idx, mutate.IndexAddendum{Add: img, Descriptor: v1.Descriptor{Platform: &v1.Platform{OS: "linux", Architecture: arch}}})
	}
	ref, err := name.NewTag(e.repository + ":" + tag)
	fail(err)
	fail(remote.WriteIndex(ref, idx, remote.WithTransport(&basicAuth{e.client.Transport})))
	d, err := idx.Digest()
	fail(err)
	return ref.String() + "@" + d.String()
}

type basicAuth struct{ base http.RoundTripper }

func (a *basicAuth) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.SetBasicAuth("siti", cargoToken)
	r.URL.Scheme = "https"
	return a.base.RoundTrip(r)
}

func (e *cargoEnv) release(tag string) string {
	return e.push(tag, strings.Replace(cargoBox, "VERSION", tag, 1))
}

func (e *cargoEnv) try(args ...string) (int, string, string) {
	return run(append([]string{"setup", "cargo", "--timeout", "8s"}, args...)...)
}

func (e *cargoEnv) setup(args ...string) string {
	e.t.Helper()
	code, out, stderr := e.try(append([]string{"--username", "siti", "--token-file", e.token}, args...)...)
	if code != 0 {
		e.t.Fatalf("kt setup cargo %v: %d %s %s", args, code, out, stderr)
	}
	return out
}

func (e *cargoEnv) refuse(want string, args ...string) {
	e.t.Helper()
	before := e.state()
	if code, out, stderr := e.try(args...); code == 0 || !strings.Contains(stderr, want) {
		e.t.Errorf("kt setup cargo %v: %d %s %s", args, code, out, stderr)
	}
	if e.state() != before {
		e.t.Errorf("kt setup cargo %v changed the cluster", args)
	}
}

func (e *cargoEnv) secretOf(name string) map[string][]byte {
	e.t.Helper()
	v, err := e.m.SecretValues(master.CargoBox, name)
	if err != nil {
		e.t.Fatal(err)
	}
	return v
}

// box is what runs: the revision, the image, and the host.
func (e *cargoEnv) box() (int64, cargoOptions, string) {
	e.t.Helper()
	rec, err := e.m.GetBox(master.CargoBox)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, w := range rec.Bundle.Workloads {
		if w.Name == "cargo" {
			return rec.Revision, installedCargo(&rec.Bundle), w.Spec.Image
		}
	}
	e.t.Fatal("no workload cargo")
	return 0, cargoOptions{}, ""
}

func TestSetupCargo(t *testing.T) {
	e := startCargo(t)
	e.release("v0.1.0")
	img := e.release("v0.10.0")
	e.release("v0.9.0")
	e.push("latest", "not a box")
	e.push("v1.0.0-rc.1", "not a box")
	e.traefik()
	e.write(filepath.Join(e.settings, "github.pem"), "the key")
	e.write(filepath.Join(e.settings, "KONTINER_CARGO_HARBOR_URL"), "https://registry.example.com")
	e.write(filepath.Join(e.settings, ".swp"), "of an editor")
	args := []string{"--host", "Cargo.example.com", "--settings", e.settings, "--image", e.repository, "--master-url", portalMaster}

	before := e.state()
	if out := e.setup(append(args, "--print")...); !strings.Contains(out, "image: "+img) || !strings.Contains(out, "host: cargo.example.com") || strings.Contains(out, cargoToken) {
		t.Errorf("--print: %s", out)
	}
	if files, _ := os.ReadDir(e.settings); e.state() != before || len(files) != 4 {
		t.Errorf("--print changed something: %v", files)
	}

	out := e.setup(args...)
	password := regexp.MustCompile(`^postgres://app:([0-9a-f]{48})@postgres/app\?sslmode=disable$`).FindStringSubmatch(e.file(cargoDatabaseURL))
	if password == nil {
		t.Fatalf("%s: %s", cargoDatabaseURL, e.file(cargoDatabaseURL))
	}
	for name, want := range map[string]string{cargoMasterURL: portalMaster, cargoURL: "https://cargo.example.com", cargoKeyFile: "/run/secrets/settings/github.pem"} {
		if got := e.file(name); got != want {
			t.Errorf("%s: %s", name, got)
		}
	}
	if info, err := os.Stat(filepath.Join(e.settings, cargoDatabaseURL)); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the password can be read by others: %v, %v", info.Mode(), err)
	}
	for _, secret := range []string{password[1], cargoToken, "PRIVATE KEY", "the key"} {
		if strings.Contains(out, secret) || strings.Contains(e.log.String(), secret) {
			t.Errorf("%s is in the output or a log", secret)
		}
	}
	if got := string(e.secretOf("database")["password"]); got != password[1] {
		t.Errorf("password of the database: %s", got)
	}
	settings := e.secretOf("settings")
	if len(settings) != 7 || settings[".swp"] != nil || string(settings["github.pem"]) != "the key" || !strings.Contains(string(settings[cargoDatabaseURL]), password[1]) {
		t.Errorf("settings: %d", len(settings))
	}
	if got := e.secretOf("ghcr"); string(got["password"]) != cargoToken || string(got["username"]) != "siti" || "/"+string(got["registry"]) != strings.TrimSuffix("/"+e.repository, "/team/cargo") {
		t.Errorf("token: %s %s", got["registry"], got["username"])
	}
	if cert := parsePEMCert(t, e.secretOf("kontiner")["tls.crt"]); ca.RoleOf(cert) != ca.RolePlatform || cert.Subject.CommonName != "cargo" {
		t.Errorf("certificate: %v", cert.Subject)
	}
	revision, got, image := e.box()
	if image != img || got != (cargoOptions{host: "cargo.example.com", volume: cargoVolume, repository: e.repository, version: "v0.10.0", pull: true}) {
		t.Errorf("installed %s %+v", image, got)
	}
	id := regexp.MustCompile(`kt exec (\S+) -- /kontiner-cargo platform-key`).FindStringSubmatch(out)
	if id == nil || id[1] == "INSTANCE-OF-cargo" || !strings.Contains(out, "issued the certificate") {
		t.Errorf("output: %s", out)
	}

	// Again: nothing changes.
	before = e.state()
	if out := e.setup(args...); !strings.Contains(out, "no changes") || strings.Contains(out, "issued") || strings.Contains(out, "added") || strings.Contains(out, "Next:") {
		t.Errorf("again: %s", out)
	}
	if after, _, _ := e.box(); after != revision {
		t.Errorf("revision %d, then %d", revision, after)
	}

	// A new setting and a new release go out together.
	img = e.release("v0.11.0")
	e.write(filepath.Join(e.settings, "KONTINER_CARGO_LOG_LEVEL"), "debug")
	e.setup("--settings", e.settings)
	after, got, image := e.box()
	if after != revision+1 || image != img || got.host != "cargo.example.com" || string(e.secretOf("settings")["KONTINER_CARGO_LOG_LEVEL"]) != "debug" {
		t.Errorf("update: revision %d, then %d with %s %+v", revision, after, image, got)
	}
	// Without the settings, they stay.
	e.release("v0.12.0")
	e.setup()
	if _, got, _ := e.box(); got.version != "v0.12.0" || len(e.secretOf("settings")) != 8 {
		t.Errorf("without settings: %+v", got)
	}
	// So does a restored volume.
	e.setup("--volume", "restored")
	e.release("v0.13.0")
	e.setup()
	rec, _ := e.m.GetBox(master.CargoBox)
	if _, got, _ := e.box(); got.volume != "restored" || got.version != "v0.13.0" || len(rec.Bundle.Volumes) != 1 || rec.Bundle.Volumes[0] != "restored" {
		t.Errorf("volume: %+v", got)
	}

	token := []string{"--username", "siti", "--token-file", e.token}
	e.refuse("does not know the tables", append(token, "--version", "v0.12.0")...)
	e.push("v0.14.0", strings.Replace(cargoBox, "name: plugin-kontiner-cargo", "name: plugin-other", 1))
	e.refuse("update kt", token...)
}

func TestSetupCargoRefuses(t *testing.T) {
	e := startCargo(t)
	token := []string{"--username", "siti", "--token-file", e.token}
	args := append(slices.Clone(token), "--host", "cargo.example.com", "--settings", e.settings, "--image", e.repository, "--master-url", portalMaster)
	e.push("latest", "not a box")
	e.refuse("has no release", args...)
	e.release("v0.1.0")
	e.refuse("run kt setup traefik first", args...)
	e.traefik()
	time.Sleep(50 * time.Millisecond)
	e.refuse("needs --host and --settings", append(slices.Clone(token), "--host", "cargo.example.com")...)
	e.refuse("needs --host and --settings", append(slices.Clone(token), "--settings", e.settings)...)
	e.refuse("go together", "--host", "x.example.com", "--settings", e.settings, "--username", "siti")
	e.refuse("read:packages", args[4:]...)
	e.refuse("MANIFEST_UNKNOWN", append(slices.Clone(args), "--version", "v9.9.9")...)
	e.refuse("--master-url", args[:len(args)-2]...)

	pem := filepath.Join(e.settings, cargoKeyFile)
	e.write(pem, "/run/secrets/settings/app.pem")
	e.refuse("names the file app.pem", args...)
	_ = os.Remove(pem)
	url := filepath.Join(e.settings, cargoDatabaseURL)
	for _, bad := range []string{"postgres://app@postgres/app", "postgres://app:it's@postgres/app", "postgres://app:secret%zz@postgres/app"} {
		e.write(url, bad)
		e.refuse(cargoDatabaseURL, args...)
	}
	_ = os.Remove(url)
	empty := filepath.Join(t.TempDir(), "token")
	e.write(empty, "a b")
	e.refuse("one line", append(slices.Clone(args), "--token-file", empty)...)
	if files, _ := os.ReadDir(e.settings); len(files) != 1 {
		t.Errorf("a refused run wrote settings: %v", files)
	}

	// A database from before, whose password is lost.
	e.setup(args[4:]...)
	_ = os.Remove(url)
	e.refuse("put the file of the first install back", args...)
}

// A certificate near its end is replaced, and the instance gets the new one.
func TestSetupCargoRenews(t *testing.T) {
	e := startCargo(t)
	e.release("v0.1.0")
	e.traefik()
	e.setup("--host", "cargo.example.com", "--settings", e.settings, "--image", e.repository, "--master-url", portalMaster)
	revision, _, _ := e.box()
	cert, key, err := e.m.CA.IssueClientFor("cargo", ca.RolePlatform, 59*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.m.PutSecret(master.CargoBox, "kontiner", "", sdk.SecretUpdate{Values: map[string][]byte{"ca.crt": e.m.CA.CertPEM(), "tls.crt": cert, "tls.key": key}}); err != nil {
		t.Fatal(err)
	}
	if out := e.setup(); !strings.Contains(out, "issued the certificate") {
		t.Errorf("59 days left: %s", out)
	}
	if after, _, _ := e.box(); after != revision+1 {
		t.Errorf("revision %d, then %d", revision, after)
	}
}
