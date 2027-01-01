package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"go.yaml.in/yaml/v3"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/client"
	"github.com/savana-id/kontiner/internal/deploy"
	"github.com/savana-id/kontiner/internal/image"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/traefik"
	"github.com/savana-id/kontiner/internal/version"
	"github.com/savana-id/kontiner/sdk"
)

const (
	cargoImage  = "ghcr.io/savana-id/kontiner-cargo"
	cargoVolume = "kontiner-cargo-data" // in the Box of a release
	cargoPull   = "ghcr"                // the Secret with the token for the image
	cargoMount  = "/run/secrets/settings/"

	cargoDatabaseURL = "KONTINER_CARGO_DATABASE_URL"
	cargoMasterURL   = "KONTINER_CARGO_KONTINER_URL"
	cargoURL         = "KONTINER_CARGO_URL"
	cargoKeyFile     = "KONTINER_CARGO_GITHUB_PRIVATE_KEY_FILE"
)

// cargoTransport reaches the registry. Tests replace it.
var cargoTransport http.RoundTripper

func runSetupCargo(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt setup cargo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: kt setup cargo --host HOST --settings DIR --username USER --token-file FILE
                      [--version vX.Y.Z] [--master-url https://HOST:PORT] [--print]

Installs or updates Kontiner Cargo, which deploys the applications of customers
from GitHub, as the system Box "`+master.CargoBox+`". It is served at
https://HOST/ through Traefik (kt setup traefik first).

DIR has one file for each setting of Kontiner Cargo, with its name, and the
private key of the GitHub App as github.pem. This command adds the settings that
it knows, such as the password of a new database. Keep DIR in a safe place: the
cluster never gives the settings back.

The token is a classic one of GitHub with only read:packages. It goes into the
cluster too, which pulls the image with it.

Safe to re-run, which also updates to the newest release. Without --host, the
host stays, and without --settings, the settings. The certificate for the API of
Kontiner is made here, and replaced within 60 days of its end.

`)
		fs.PrintDefaults()
	}
	host := fs.String("host", "", "host name of Kontiner Cargo (default: keep the current one)")
	settingsDir := fs.String("settings", "", "directory with the settings (default: keep the current ones)")
	username := fs.String("username", "", "user of the registry, for --token-file")
	tokenFile := fs.String("token-file", "", "file with the token that reads the image, or - for stdin")
	release := fs.String("version", "", "release to install, such as v0.2.0 (default: the newest)")
	repository := fs.String("image", "", "repository of the image, such as one with your own copy (default: keep the current one, or "+cargoImage+")")
	masterURL := fs.String("master-url", "", "API address instances can reach, for a new setting "+cargoMasterURL+" (default: the context's server unless it is loopback)")
	volume := fs.String("volume", "", "volume with the database, for example a restored one (default: keep the current one, or "+cargoVolume+")")
	timeout := fs.Duration("timeout", 15*time.Minute, "stop waiting after this long (the rollout keeps going)")
	printOnly := fs.Bool("print", false, "print the manifest and change nothing")
	o := connFlags(fs)
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return deploy.ExitInvalid
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return deploy.ExitInvalid
	}
	invalid := func(format string, args ...any) int {
		fmt.Fprintf(stderr, format+"\n", args...)
		return deploy.ExitInvalid
	}
	if (*username == "") != (*tokenFile == "") {
		return invalid("--username and --token-file go together")
	}
	r, err := o.Resolve()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return deploy.ExitUnreachable
	}
	c, err := client.New(r)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return deploy.ExitUnreachable
	}
	ctx := context.Background()

	current, err := boxBundle(ctx, c, master.CargoBox)
	if err != nil {
		return apiExit(err, stderr)
	}
	opts := installedCargo(current)
	if *host != "" {
		opts.host = strings.ToLower(*host)
	}
	if *volume != "" {
		opts.volume = *volume
	}
	if *repository != "" {
		opts.repository = *repository
	}
	if opts.host == "" || current == nil && *settingsDir == "" {
		return invalid("the first install needs --host and --settings, for example: kt setup cargo --host cargo.example.com --settings settings --username USER --token-file token")
	}

	// The image, which has the Box of its release.
	var pull map[string][]byte
	if *tokenFile != "" {
		token, err := readToken(*tokenFile)
		if err != nil {
			return invalid("--token-file: %v", err)
		}
		registry, _, _ := strings.Cut(opts.repository, "/")
		pull = map[string][]byte{"registry": []byte(registry), "username": []byte(*username), "password": []byte(token)}
		opts.pull = true
	}
	box, err := opts.box(ctx, *release, pull)
	if err != nil {
		var te *transport.Error
		if errors.As(err, &te) && (te.StatusCode == http.StatusUnauthorized || te.StatusCode == http.StatusForbidden) {
			return invalid("the image cannot be read: %v\npass --username and --token-file, with a classic token of GitHub that has read:packages", err)
		}
		return invalid("%v", err)
	}
	if *printOnly {
		_, _ = stdout.Write(box)
		return 0
	}
	ingress, err := boxBundle(ctx, c, traefik.Box)
	if err != nil {
		return apiExit(err, stderr)
	}
	if ingress == nil {
		return invalid("Kontiner Cargo is served through Traefik, which is not set up: run kt setup traefik first")
	}
	secrets := map[string]map[string][]byte{}
	if pull != nil {
		secrets[cargoPull] = pull
	}
	if *settingsDir != "" {
		var volumes struct {
			Items []master.VolumeSummary `json:"items"`
		}
		if err := c.JSON(ctx, "GET", "/api/v1/volumes", nil, &volumes); err != nil {
			return apiExit(err, stderr)
		}
		api := *masterURL
		if api == "" && !loopback(r.Server) {
			api = r.Server
		}
		newDatabase := !slices.ContainsFunc(volumes.Items, func(v master.VolumeSummary) bool { return v.Name == opts.volume })
		settings, password, err := cargoSettings(*settingsDir, opts.host, api, newDatabase, stdout)
		if err != nil {
			return invalid("%v", err)
		}
		secrets["settings"], secrets["database"] = settings, map[string][]byte{"password": []byte(password)}
	}

	// Before the Box, whose instance starts with the certificate. An older
	// master does not know this, and then nothing was changed.
	var cert api.BoxIdentity
	if err := c.JSON(ctx, "POST", "/api/v1/cargo/identity", nil, &cert); err != nil {
		var ae *client.APIError
		if errors.As(err, &ae) && ae.Status == http.StatusNotFound {
			return invalid("the master is too old for kt setup cargo: update it first")
		}
		return apiExit(err, stderr)
	}
	if cert.Issued {
		fmt.Fprintf(stdout, "issued the certificate %q with the role platform, valid until %s\n", master.CargoIdentity, cert.NotAfter.Format(time.DateOnly))
	}
	for _, name := range slices.Sorted(maps.Keys(secrets)) {
		// The Box is applied with them below, in one rollout.
		if err := c.JSON(ctx, "PUT", "/api/v1/boxes/"+master.CargoBox+"/secrets/"+name+"?rollout=false", sdk.SecretUpdate{Values: secrets[name]}, nil); err != nil {
			return apiExit(err, stderr)
		}
	}
	hdr := http.Header{"Content-Type": {"application/yaml"}, "Idempotency-Key": {newKey()}}
	var res applyResponse
	if err := c.Do(ctx, "POST", "/api/v1/apply", hdr, bytes.NewReader(box), &res); err != nil {
		if len(secrets) > 0 || cert.Issued {
			fmt.Fprintln(stderr, "the Secrets are saved, but the Box is not applied: run this again")
		}
		return apiExit(err, stderr)
	}
	change := "no changes"
	if res.Changed {
		change = fmt.Sprintf("revision %d recorded", res.Revision)
	}
	fmt.Fprintf(stdout, "box %s: %s; operation %s %s\n", res.Box, change, res.OperationID, res.Phase)
	if code := waitFor(ctx, c, res.Result, *timeout, "text", stdout, stderr); code != deploy.ExitSucceeded {
		return code
	}
	fmt.Fprintf(stdout, "\nKontiner Cargo %s is at https://%s/ (point the host's DNS at the Traefik worker).\n", opts.version, opts.host)
	if current == nil {
		printCargoNext(ctx, c, stdout)
	}
	return 0
}

// cargoOptions are what a run keeps of the Box of an earlier one.
type cargoOptions struct {
	host, volume, repository, version string
	pull                              bool // with the Secret cargoPull
}

func installedCargo(b *manifest.Bundle) cargoOptions {
	o := cargoOptions{volume: cargoVolume, repository: cargoImage}
	if b == nil {
		return o
	}
	for _, i := range b.Ingresses {
		if i.Name == "cargo" {
			o.host = i.Spec.Host
		}
	}
	for _, w := range b.Workloads {
		switch {
		case w.Name == "postgres" && len(w.Spec.Volumes) > 0:
			o.volume = w.Spec.Volumes[0].Name
		case w.Name == "cargo":
			if ref, err := image.ParseReference(w.Spec.Image); err == nil {
				o.repository, o.version = ref.Name(), ref.Tag
			}
			o.pull = len(w.Spec.ImagePullSecrets) > 0
		}
	}
	return o
}

// box returns the manifest of a release, or of the newest, for these options.
// It sets o.version.
func (o *cargoOptions) box(ctx context.Context, release string, pull map[string][]byte) ([]byte, error) {
	reg := image.Registry{Transport: cargoTransport}
	if pull != nil {
		kc, err := image.PullSecretCredentials(pull)
		if err != nil {
			return nil, err
		}
		ctx = image.WithCredentials(ctx, kc)
	}
	if release == "" {
		tags, err := reg.Tags(ctx, o.repository)
		if err != nil {
			return nil, err
		}
		if release = newestRelease(tags); release == "" {
			return nil, fmt.Errorf("%s has no release", o.repository)
		}
	}
	// An older one does not know the tables of the database.
	has, err := version.Parse(o.version)
	if want, werr := version.Parse(release); err == nil && werr == nil && has.Compare(want) > 0 {
		return nil, fmt.Errorf("version %s runs, and %s is older: it does not know the tables of the database", o.version, release)
	}
	ref, err := image.ParseReference(o.repository + ":" + release)
	if err != nil {
		return nil, err
	}
	// Any platform will do: the file is the same.
	plat := image.Platform{OS: "linux", Arch: "amd64"}
	if ref.Digest, err = reg.TagDigest(ctx, ref); err != nil {
		return nil, err
	}
	raw, err := reg.ReadFile(ctx, ref, plat, "/box.yaml", manifest.MaxBytes)
	if err != nil {
		return nil, err
	}
	o.version = release
	return o.edit(raw, ref.String())
}

var releaseRE = regexp.MustCompile(`^v\d+\.\d+\.\d+$`)

func newestRelease(tags []string) string {
	var newest string
	var is version.V
	for _, tag := range tags {
		v, err := version.Parse(tag)
		if err == nil && releaseRE.MatchString(tag) && (newest == "" || v.Compare(is) > 0) {
			newest, is = tag, v
		}
	}
	return newest
}

// edit writes the options and the image into the manifest of a release.
func (o *cargoOptions) edit(raw []byte, img string) ([]byte, error) {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	for {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("box.yaml of the image: %w", err)
		}
		spec := atYAML(&doc, "spec")
		switch atYAML(&doc, "kind").Value + " " + atYAML(&doc, "metadata", "name").Value {
		case "Workload cargo":
			setYAML(spec, "image", img)
			if o.pull {
				setYAML(spec, "imagePullSecrets", []manifest.ImagePullSecret{{Ref: cargoPull}})
			}
		case "Ingress cargo":
			setYAML(spec, "host", o.host)
		}
		renameYAML(&doc, cargoVolume, o.volume)
		if err := enc.Encode(&doc); err != nil {
			return nil, err
		}
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	// The same as the cluster checks, so that nothing is changed for a bad one.
	b, err := manifest.Parse(bytes.NewReader(out.Bytes()))
	if err != nil {
		return nil, err
	}
	if got := installedCargo(b); b.Box != master.CargoBox || got.host != o.host || got.volume != o.volume || got.repository != o.repository {
		return nil, errors.New("box.yaml of the image is not one that this kt knows: update kt")
	}
	return out.Bytes(), nil
}

// atYAML returns the value at a path of keys, or an empty one.
func atYAML(n *yaml.Node, path ...string) *yaml.Node {
	if n.Kind == yaml.DocumentNode {
		n = n.Content[0]
	}
	for _, key := range path {
		next := &yaml.Node{}
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value == key {
				next = n.Content[i+1]
			}
		}
		n = next
	}
	return n
}

// setYAML sets a key of a mapping.
func setYAML(m *yaml.Node, key string, value any) {
	var n yaml.Node
	if n.Encode(value) != nil {
		return
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			*m.Content[i+1] = n
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: key}, &n)
}

// renameYAML changes every value that is a name.
func renameYAML(n *yaml.Node, from, to string) {
	if n.Kind == yaml.ScalarNode && n.Value == from {
		n.Value = to
	}
	for _, c := range n.Content {
		renameYAML(c, from, to)
	}
}

// cargoSettings reads the settings, and adds files for those that are missing
// and that it knows. It returns the password of the database too.
func cargoSettings(dir, host, api string, newDatabase bool, stdout io.Writer) (map[string][]byte, string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", fmt.Errorf("--settings: %w", err)
	}
	settings := map[string][]byte{}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			continue // of an editor or the system
		}
		if settings[e.Name()], err = readPluginFile(filepath.Join(dir, e.Name())); err != nil {
			return nil, "", fmt.Errorf("--settings: %w", err)
		}
	}
	add := map[string]string{}
	missing := func(name string) bool { return settings[name] == nil }
	if missing(cargoDatabaseURL) {
		// The cluster cannot give the password back, and it is set only once.
		if !newDatabase {
			return nil, "", fmt.Errorf("the database exists, and %s has no %s with its password: put the file of the first install back", dir, cargoDatabaseURL)
		}
		b := make([]byte, 24)
		if _, err := rand.Read(b); err != nil {
			return nil, "", err
		}
		add[cargoDatabaseURL] = "postgres://app:" + hex.EncodeToString(b) + "@postgres/app?sslmode=disable"
	}
	if missing(cargoMasterURL) {
		if api == "" {
			return nil, "", errors.New("the API server is a loopback address that instances cannot reach: pass --master-url https://HOST:PORT with an address in the master certificate")
		}
		add[cargoMasterURL] = api
	}
	if missing(cargoURL) && !missing("KONTINER_CARGO_HARBOR_URL") {
		add[cargoURL] = "https://" + host
	}
	if missing(cargoKeyFile) && !missing("github.pem") {
		add[cargoKeyFile] = cargoMount + "github.pem"
	}
	for name, value := range add {
		settings[name] = []byte(value + "\n")
	}
	// A wrong name here would only show as an instance that does not start.
	if f, ok := strings.CutPrefix(strings.TrimSpace(string(settings[cargoKeyFile])), cargoMount); ok && settings[f] == nil {
		return nil, "", fmt.Errorf("%s names the file %s, which %s does not have", cargoKeyFile, f, dir)
	}
	u, err := url.Parse(strings.TrimSpace(string(settings[cargoDatabaseURL])))
	if err != nil {
		return nil, "", errors.New(cargoDatabaseURL + " is no address") // without the password
	}
	password, _ := u.User.Password()
	if !regexp.MustCompile(`^[A-Za-z0-9]+$`).MatchString(password) {
		return nil, "", errors.New(cargoDatabaseURL + " must have a password of letters and digits")
	}
	// Before anything in the cluster has them.
	for _, name := range slices.Sorted(maps.Keys(add)) {
		if err := writeNewFile(filepath.Join(dir, name), settings[name]); err != nil {
			return nil, "", err
		}
		fmt.Fprintf(stdout, "added %s\n", filepath.Join(dir, name))
	}
	return settings, password, nil
}

// writeNewFile writes a file that only the user can read, and never over
// another one.
func writeNewFile(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fs.FileMode(0o600))
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	return errors.Join(err, f.Sync(), f.Close())
}

func readToken(path string) (string, error) {
	var b []byte
	var err error
	if path == "-" {
		b, err = io.ReadAll(io.LimitReader(os.Stdin, 4<<10))
	} else {
		b, err = readPluginFile(path)
	}
	token := strings.TrimSpace(string(b))
	if err == nil && (token == "" || strings.ContainsAny(token, " \t\r\n")) {
		err = errors.New("must have the token on one line, and nothing else")
	}
	return token, err
}

// printCargoNext tells what is left after the first install.
func printCargoNext(ctx context.Context, c *client.Client, stdout io.Writer) {
	id := "INSTANCE-OF-cargo"
	var list struct {
		Items []master.InstanceSummary `json:"items"`
	}
	if c.JSON(ctx, "GET", "/api/v1/instances?box="+master.CargoBox, nil, &list) == nil {
		for _, i := range list.Items {
			if i.Box == master.CargoBox && i.Workload == "cargo" && i.Ready {
				id = i.ID
			}
		}
	}
	fmt.Fprintf(stdout, `
Next:
  A real certificate for the host, as GitHub refuses the self-signed one:
    kt secret set %[1]s cargo-tls --from-file tls.crt=fullchain.pem --from-file tls.key=privkey.pem
  The first key for the API, which is shown once:
    kt exec %[2]s -- /kontiner-cargo platform-key create website
  A daily backup of the database, before customers use it: kt backup
`, master.CargoBox, id)
}
