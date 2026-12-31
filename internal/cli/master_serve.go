package cli

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/masters"
	"github.com/savana-id/kontiner/internal/podnet"
	"github.com/savana-id/kontiner/internal/store"
)

func runMasterServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	listen := fs.String("listen", ":9433", "HTTPS listen address")
	interval := fs.Duration("reconcile-interval", 2*time.Second, "how often cluster-wide tasks run and a rollout in progress is checked again")
	workers := fs.Int("controller-workers", 8, "how many Boxes the controller rolls out at once")
	systemd := fs.Bool("systemd", false, "notify a systemd Type=notify service when the API is ready")
	storeOpts := etcdFlags(fs)
	peerOpts := peerFlags(fs)
	hosts := fs.String("advertise", "", "comma-separated DNS names and IPs workers use to reach the API (required)")
	publicListen := fs.String("public-listen", "", "also serve operators and CI outside the private network on this address (off by default; see docs/setup-master.md)")
	publicAddr := fs.String("public-address", "", "with --public-listen: the master's public IPv4 or IPv6 address, as clients dial it (no DNS name)")
	platformAddrs := fs.String("platform-addresses", "", "comma-separated IPv4 addresses or networks of the platform, such as its registry and databases: applications of tenants reach only port 443 there, as on the masters")
	publicMaxLife := fs.Duration("public-max-cert-lifetime", api.DefaultPublicMaxCertLifetime, "with --public-listen: refuse client certificates valid for longer than this")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var publicIP net.IP
	if *publicListen != "" || *publicAddr != "" {
		publicIP = net.ParseIP(*publicAddr)
		if *publicListen == "" || publicIP == nil {
			fmt.Fprintln(stderr, "--public-listen and --public-address go together; --public-address must be an IP address, e.g. --public-listen :9443 --public-address 203.0.113.10")
			return 2
		}
		if *publicListen == *listen {
			fmt.Fprintln(stderr, "--public-listen must differ from --listen")
			return 2
		}
	}
	if *systemd {
		if err := requireSystemdSocket(); err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	var names []string
	for _, h := range strings.Split(*hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			names = append(names, h)
		}
	}
	if len(names) == 0 {
		fmt.Fprintln(stderr, "--advertise is required, e.g. --advertise kontiner.lab.example,10.0.0.5")
		return 2
	}
	var platform []string
	for _, a := range strings.Split(*platformAddrs, ",") {
		if a = strings.TrimSpace(a); a == "" {
			continue
		}
		if _, err := podnet.ParsePlatform(a); err != nil {
			fmt.Fprintln(stderr, "--platform-addresses:", err)
			return 2
		}
		platform = append(platform, a)
	}
	so, err := storeOpts()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if so.Peers, err = peerOpts(); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if *workers < 1 {
		fmt.Fprintln(stderr, "kt master serve: --controller-workers must be at least 1")
		return 2
	}
	self := master.NewAddress(names[0], names, *listen, publicIP, *publicListen)
	if so.Peers != nil {
		self.Name = so.Peers.Name
	} else if self.API != "" {
		self.Name, _, _ = net.SplitHostPort(self.API)
	}
	m, err := master.BootstrapWith(*dataDir, so)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer m.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", *listen)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer ln.Close()
	var pln net.Listener
	if publicIP != nil {
		if pln, err = (&net.ListenConfig{}).Listen(ctx, "tcp", *publicListen); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer pln.Close()
	}
	if so.Peers != nil && self.API == "" {
		fmt.Fprintln(stderr, "other masters, workers, and kt cannot find this master: it needs a --listen address and an --advertise name that they can reach")
	}
	if err := m.Announce(self); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	ready := func() error { return nil }
	if *systemd {
		ready = sync.OnceValue(notifySystemdReady)
	}
	// Waiting for its turn is a good state too: do not let systemd end it. A
	// lease that this master itself left behind in a crash ends before that.
	waited := time.AfterFunc(store.LeaderTTL+5*time.Second, func() {
		if err := ready(); err != nil {
			fmt.Fprintln(stderr, err)
		}
	})
	pass := m.NewPassThrough(self.Name)
	pass.Serve(ln, false)
	if pln != nil {
		pass.Serve(pln, true)
	}
	err = m.Lead(ctx, self.Name, func(leader string) {
		fmt.Fprintf(stdout, "master %s leads: waiting to take over\n", leader)
	})
	pass.Stop()
	waited.Stop()
	if errors.Is(err, context.Canceled) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	// Connections that other masters pass through end here, so the certificate
	// names them all, and is due when they change.
	var all atomic.Pointer[[]master.Address]
	all.Store(&[]master.Address{})
	var certDue, publicCertDue atomic.Bool
	m.SetPlatform(platform, []master.Address{self})
	first := make(chan struct{})
	go func() {
		once := sync.OnceFunc(func() { close(first) })
		defer once()
		m.WatchAddresses(ctx, 3*time.Second, func(as []master.Address) {
			all.Store(&as)
			m.SetPlatform(platform, append([]master.Address{self}, as...))
			certDue.Store(true)
			publicCertDue.Store(true)
			once()
		})
	}()
	select {
	case <-first:
	case <-time.After(5 * time.Second):
	}
	list := func(public bool) func() []string {
		return func() []string { return master.ServerURLs(*all.Load(), public) }
	}
	tlsCfg, err := api.RenewingTLSConfig(m.CA, func(now time.Time) ([]byte, []byte, error) {
		hosts := slices.Clone(names)
		for _, a := range *all.Load() {
			for _, h := range a.Hosts {
				if !slices.Contains(hosts, h) {
					hosts = append(hosts, h)
				}
			}
		}
		certPEM, keyPEM, issued, err := m.APIServerCert(hosts, now)
		if issued {
			fmt.Fprintf(stdout, "issued API server certificate for %s\n", strings.Join(hosts, ", "))
		}
		return certPEM, keyPEM, err
	}, &certDue, nil)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	server := &api.Server{M: m}
	handler, err := server.Handler() // the private listener
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	requests, endRequests := context.WithCancel(context.Background())
	defer endRequests()
	base := func(net.Listener) context.Context { return requests }
	var public *http.Server
	if publicIP != nil {
		ptls, err := api.PublicRenewingTLSConfig(m.CA, func(now time.Time) ([]byte, []byte, error) {
			var others []string
			for _, a := range *all.Load() {
				if h, _, err := net.SplitHostPort(a.Public); err == nil && h != publicIP.String() {
					others = append(others, h)
				}
			}
			certPEM, keyPEM, issued, err := m.PublicServerCert(publicIP, others, now)
			if issued {
				fmt.Fprintf(stdout, "issued public API server certificate for %s\n", strings.Join(append([]string{publicIP.String()}, others...), ", "))
			}
			return certPEM, keyPEM, err
		}, &publicCertDue, nil)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		public = &http.Server{
			Handler: masters.WithHeader(server.PublicHandler(handler, *publicMaxLife), list(true)), TLSConfig: ptls,
			BaseContext: base, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second,
			IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 64 << 10,
		}
	}
	srv := &http.Server{
		Handler: masters.WithHeader(handler, list(false)), TLSConfig: tlsCfg,
		BaseContext: base, ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second,
		IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 64 << 10,
	}
	if err := ready(); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	go (&master.Controller{M: m, Workers: *workers, Interval: *interval, Log: stderr}).Run(ctx)
	fmt.Fprintf(stdout, "kontiner API listening on https://%s\n", ln.Addr())
	done := make(chan error, 2)
	go func() { done <- srv.ServeTLS(ln, "", "") }()
	if public != nil {
		fmt.Fprintf(stdout, "kontiner public API listening on https://%s for %s (operator and deployer only)\n", pln.Addr(), publicIP)
		go func() { done <- public.ServeTLS(pln, "", "") }()
	}
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintln(stderr, err)
			return 1
		}
	case <-m.Lost():
		// Nothing it could still do would be stored: let another one work, and
		// have systemd start this one again.
		fmt.Fprintln(stderr, store.ErrNotLeader)
		return 1
	case <-ctx.Done():
		shut, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Workers wait up to 20 seconds in a request for something new. The next
		// master cannot lead before they have gone.
		defer time.AfterFunc(time.Second, endRequests).Stop()
		if public != nil {
			_ = public.Shutdown(shut)
		}
		if err := srv.Shutdown(shut); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fmt.Fprintln(stdout, "kontiner API stopped")
	}
	return 0
}

// runMasterUser manages client identities on the master host (which holds
// the CA key and the state): the private admin path.
func runMasterUser(args []string, stdout, stderr io.Writer) int {
	usage := `Usage:
  kt master user create NAME --role operator|deployer|monitoring --out DIR [--valid-for D] [--box BOX]
  kt master user rotate NAME --role ... --out DIR [--valid-for D] [--box BOX]   (revoke NAME's certificates, issue a new one)
  kt master user revoke NAME [--reason TEXT]       every certificate issued to NAME so far
  kt master user revoke --cert FILE [--reason TEXT] one certificate
  kt master user revoked                            list revocations`
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	switch args[0] {
	case "create", "rotate":
		return runMasterUserIssue(args[0], args[1:], usage, stdout, stderr)
	case "revoke":
		return runMasterUserRevoke(args[1:], stdout, stderr)
	case "revoked":
		return runMasterUserRevoked(args[1:], stdout, stderr)
	}
	fmt.Fprintln(stderr, usage)
	return 2
}

// runMasterUserIssue issues a client identity for an operator, CI pipeline,
// or Prometheus; rotate first revokes every earlier certificate of NAME.
func runMasterUserIssue(verb string, args []string, usage string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master user "+verb, flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	tenantName := fs.String("tenant", "", "tenant for tenant-admin or tenant-deployer")
	role := fs.String("role", "operator", "operator, deployer, monitoring, platform, tenant-admin or tenant-deployer")
	out := fs.String("out", "", "directory to write client.crt, client.key, ca.crt (created, mode 0700)")
	validFor := fs.Duration("valid-for", 0, "certificate lifetime (default: 720h for deployer, 8760h otherwise; 1h-8760h; the public listener accepts at most 720h)")
	storeOpts := etcdFlags(fs)
	var boxes stringList
	fs.Var(&boxes, "box", "deployer only: limit the identity to this Box (repeatable; default every Box)")
	if len(args) < 1 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	name := args[0]
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	roles := map[string]string{"platform": ca.RolePlatform, "tenant-admin": ca.RoleTenantAdmin, "tenant-deployer": ca.RoleTenantDeployer, "operator": ca.RoleOperator, "monitoring": ca.RoleMonitoring, "deployer": ca.RoleDeployer}
	r, ok := roles[*role]
	if r == ca.RoleTenantAdmin || r == ca.RoleTenantDeployer {
		if len(boxes) > 0 || *tenantName == "" {
			fmt.Fprintln(stderr, "tenant roles require --tenant and forbid --box")
			return 2
		}
		boxes = append(boxes, *tenantName)
	} else if *tenantName != "" {
		fmt.Fprintln(stderr, "--tenant requires a tenant role")
		return 2
	}
	if !ok || *out == "" {
		fmt.Fprintln(stderr, "--role must be operator, platform, tenant-admin, tenant-deployer, deployer, or monitoring, and --out is required")
		return 2
	}
	m, err := master.OpenAuthority(*dataDir)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *validFor == 0 {
		*validFor = ca.MaxClientValidity
		if r == ca.RoleDeployer {
			*validFor = 30 * 24 * time.Hour // CI identities are short-lived: rotate the secret monthly
		}
	}
	for _, b := range boxes {
		if master.SystemBox(b) {
			fmt.Fprintf(stderr, "Box %s is a system Box: only operators may use it, so a deployer cannot be scoped to it\n", b)
			return 2
		}
	}
	if verb == "rotate" {
		so, err := storeOpts()
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		rev, err := revoke(*dataDir, so, func(kv store.KV) (master.Revocation, error) {
			return master.RevokeName(kv, name, "rotated", time.Now())
		})
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fmt.Fprintf(stdout, "revoked every certificate of %q issued before %s\n", name, rev.IssuedFrom().Format(time.RFC3339))
		// Certificate times have one-second precision: the new one must
		// be issued at or after the cut-off.
		time.Sleep(time.Until(rev.IssuedFrom()))
	}
	certPEM, keyPEM, err := m.CA.IssueClientFor(name, r, *validFor, boxes...)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if err := os.MkdirAll(*out, 0o700); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, f := range []struct {
		name string
		data []byte
		mode os.FileMode
	}{{"client.key", keyPEM, 0o600}, {"client.crt", certPEM, 0o644}, {"ca.crt", m.CA.CertPEM(), 0o644}} {
		p := filepath.Join(*out, f.name)
		if err := os.WriteFile(p, f.data, f.mode); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if err := os.Chmod(p, f.mode); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	fmt.Fprintf(stdout, "issued %s identity %q to %s (valid until %s)\n", *role, name, *out,
		time.Now().Add(*validFor).UTC().Format(time.RFC3339))
	if len(boxes) > 0 {
		fmt.Fprintf(stdout, "scoped to Box(es): %s\n", strings.Join(boxes, ", "))
	}
	return 0
}

func runMasterUserRevoke(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master user revoke", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	certFile := fs.String("cert", "", "revoke only this certificate (PEM)")
	reason := fs.String("reason", "", "why (recorded with the revocation)")
	storeOpts := etcdFlags(fs)
	var name string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		name, args = args[0], args[1:]
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if (name == "") == (*certFile == "") {
		fmt.Fprintln(stderr, "Usage: kt master user revoke NAME | --cert FILE   [--reason TEXT]")
		return 2
	}
	so, err := storeOpts()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	var cert *x509.Certificate
	if *certFile != "" {
		raw, err := os.ReadFile(*certFile)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		b, _ := pem.Decode(raw)
		if b == nil || b.Type != "CERTIFICATE" {
			fmt.Fprintf(stderr, "%s: no PEM certificate\n", *certFile)
			return 1
		}
		if cert, err = x509.ParseCertificate(b.Bytes); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
	}
	rev, err := revoke(*dataDir, so, func(kv store.KV) (master.Revocation, error) {
		if cert != nil {
			return master.RevokeCertificate(kv, cert, *reason, time.Now())
		}
		return master.RevokeName(kv, name, *reason, time.Now())
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if rev.Serial != "" {
		fmt.Fprintf(stdout, "revoked certificate %s of %q; the API refuses it within %s\n", rev.Serial, rev.Name, master.RevocationRefresh)
	} else {
		fmt.Fprintf(stdout, "revoked every certificate of %q issued so far; the API refuses them within %s\n", rev.Name, master.RevocationRefresh)
	}
	return 0
}

func runMasterUserRevoked(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master user revoked", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	storeOpts := etcdFlags(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	so, err := storeOpts()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	kv, err := master.OpenAdminState(*dataDir, so)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer kv.Close()
	rs, err := master.ListRevocations(kv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	for _, r := range rs {
		what := "certificates issued before " + r.IssuedFrom().Format(time.RFC3339)
		if r.Serial != "" {
			what = "certificate " + r.Serial + " (expires " + r.NotAfter.Format(time.RFC3339) + ")"
		}
		line := fmt.Sprintf("%s: %s, revoked %s", r.Name, what, r.RevokedAt.Format(time.RFC3339))
		if r.Reason != "" {
			line += ": " + r.Reason
		}
		fmt.Fprintln(stdout, line)
	}
	return 0
}

func revoke(dataDir string, so master.StoreOptions, fn func(store.KV) (master.Revocation, error)) (master.Revocation, error) {
	kv, err := master.OpenAdminState(dataDir, so)
	if err != nil {
		return master.Revocation{}, err
	}
	defer kv.Close()
	return fn(kv)
}

func runMasterBackup(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	out := fs.String("out", "", "backup file to write (mode 0600)")
	storeOpts := etcdFlags(fs)
	if err := fs.Parse(args); err != nil || *out == "" {
		fmt.Fprintln(stderr, "Usage: kt master backup --out FILE")
		return 2
	}
	so, err := storeOpts()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	tmp := *out + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	err = master.BackupWith(*dataDir, so, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, *out)
	}
	if err != nil {
		os.Remove(tmp)
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "control-plane state backed up to %s (back up %s separately and securely)\n", *out, filepath.Join(*dataDir, "master", "pki"))
	return 0
}

func runMasterRestore(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt master restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	from := fs.String("from", "", "backup file written by `kt master backup`")
	force := fs.Bool("force", false, "restore even if the backup records workers that cannot honour the restore hold")
	newHost := fs.Bool("new-host", false, "the old master host is gone for good: the system worker of this host takes the place of the old one")
	storeOpts := etcdFlags(fs)
	if err := fs.Parse(args); err != nil || *from == "" {
		fmt.Fprintln(stderr, "Usage: kt master restore --from FILE [--new-host] [--force]   (with the master stopped)")
		return 2
	}
	so, err := storeOpts()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	f, err := os.Open(*from)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer f.Close()
	res, err := master.RestoreChecked(*dataDir, so, f, master.RestoreOptions{Force: *force, NewHost: *newHost})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "state restored; control-plane epoch is now %d.\n", res.Epoch)
	fmt.Fprintln(stdout, "Restore hold: workloads with volumes stay stopped and no volume copy is deleted until every worker has resynced and reported its copies. Start the master, then follow it with `kt restore status`.")
	if len(res.LostVolumes) > 0 {
		fmt.Fprintln(stdout, "The old system worker held these volumes. Restore them before you start this host, or it makes empty ones:")
		for _, v := range res.LostVolumes {
			fmt.Fprintf(stdout, "  kt backup restore %s --as %s --node %s --identity FILE\n", v, v, cluster.SystemWorkerName)
		}
	}
	return 0
}

// stringList is a repeatable string flag.
type stringList []string

func (l *stringList) String() string     { return strings.Join(*l, ",") }
func (l *stringList) Set(v string) error { *l = append(*l, v); return nil }
