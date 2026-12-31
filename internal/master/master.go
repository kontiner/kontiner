// Package master bootstraps the Kontiner control plane's local state: the
// data-directory layout, the cluster CA, and the enrollment token store.
// Running etcd and the API as bootstrap containers is a separate runtime
// concern (like the registry) and is not handled here.
package master

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/savana-id/kontiner/internal/hpa"
	"github.com/savana-id/kontiner/internal/version"
	"github.com/savana-id/kontiner/internal/vertical"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/enroll"
	"github.com/savana-id/kontiner/internal/operation"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/sdk"
)

const caCommonName = "kontiner-ca"

// MaxTokenTTL caps how long an enrollment token may be valid.
const MaxTokenTTL = 24 * time.Hour

// Master holds the bootstrapped control-plane state.
type Master struct {
	DataDir    string
	CA         *ca.CA
	Tokens     *enroll.Store
	Nodes      *cluster.NodeRegistry
	Operations *operation.Store
	// KV is the control-plane store backing the registries above.
	KV store.KV
	// Autoscaler is the horizontal autoscaler's state; the Controller
	// drives it (ScaleWorkloads) and metrics read it. Bootstrap creates it;
	// nil disables autoscaling and the HPA series.
	Autoscaler *hpa.Autoscaler
	// Vertical holds the latest vertical recommendations for display. Nil
	// until the recommendation controller runs.
	Vertical *vertical.Board

	usageMeter usageMeter
	// platform are the addresses that tenants reach only on port 443.
	platform atomic.Pointer[[]string]
	// Version is the master's build version for the worker skew check.
	// Bootstrap sets it to version.Version.
	Version string
	// CACreated reports whether this bootstrap created the CA (vs. loaded one).
	CACreated bool

	// sched serializes placement: choosing nodes reads the free capacity
	// of every node, so two Boxes placed at once must not both take it.
	sched sync.Mutex
	// limits keeps a Box's limits as they are from the check of a new
	// revision until it is recorded.
	limits sync.Mutex
	// kick, when a Controller runs, queues a Box whose state changed.
	kick atomic.Pointer[func(box string)]
	// objWatch wakes the watchers of plugin objects (WatchObjects).
	objWatch notifier
	// changes wakes the workers waiting for new work (WatchChanges).
	changes changeFeed
	// revocations caches the revoked client identities for the API.
	revocations revocationCache
	// started is when this process opened the state, and clock the time
	// silentNodes compares heartbeats with (nil: time.Now).
	started time.Time
	clock   func() time.Time

	stopPeers func() // ends the renewal of the etcd member's certificate

	suspectMu sync.Mutex
	suspects  map[string]*suspicion // by volume (autofailover.go)
	// short holds the Boxes that had lost instances at the last look of
	// repairBoxes.
	short   map[string]bool
	shortMu sync.Mutex
	// simulated: this is a copy that a preview tries things on. No ingress
	// controller reads its routes.
	simulated bool
}

// notify tells the running Controller, if any, that box needs work.
func (m *Master) notify(box string) {
	if f := m.kick.Load(); f != nil && box != "" {
		(*f)(box)
	}
}

func pkiDir(dataDir string) string     { return filepath.Join(dataDir, "master", "pki") }
func tokensPath(dataDir string) string { return filepath.Join(dataDir, "master", "tokens.json") }
func statePath(dataDir string) string  { return filepath.Join(dataDir, "master", "state.json") }

// OpenAuthority loads only the CA, without the control-plane state, so that
// commands on the master host can issue identities while `master serve` holds
// the state. Bootstrap must have run first. See OpenAdmin for more.
func OpenAuthority(dataDir string) (*Master, error) {
	authority, existed, err := ca.LoadFrom(pkiDir(dataDir))
	if errors.Is(err, fs.ErrPermission) {
		return nil, fmt.Errorf("%w: this command reads the master's own files: run it with sudo", err)
	}
	if err != nil {
		return nil, err
	}
	if !existed {
		return nil, fmt.Errorf("no cluster CA in %s: this command works on the master's own files, not through the API. "+
			"Run it on the master host, with --data-dir if they are elsewhere (the installer uses /var/lib/kontiner-master). "+
			"Only a new cluster needs `kt master init`", pkiDir(dataDir))
	}
	return &Master{DataDir: dataDir, CA: authority, Version: version.Version}, nil
}

// OpenAdmin is OpenAuthority with the state too, whether or not the master
// runs (OpenAdminState): for tokens and keys. Close it.
func OpenAdmin(dataDir string, o StoreOptions) (*Master, error) {
	m, err := OpenAuthority(dataDir)
	if err != nil {
		return nil, err
	}
	if len(o.EtcdEndpoints) == 0 && !store.EmbeddedRunning(etcdDir(dataDir)) {
		if _, err := os.Stat(etcdDir(dataDir)); errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("no state in %s: with an external etcd, pass the same --etcd-* options as to kt master serve", etcdDir(dataDir))
		}
		if err := asOwner(dataDir); err != nil {
			return nil, err
		}
	}
	kv, err := OpenAdminState(dataDir, o)
	if err != nil {
		return nil, err
	}
	m.KV, m.Tokens, m.Nodes = kv, enroll.NewStore(kv), cluster.NewNodeRegistry(kv)
	return m, nil
}

// Close releases the control-plane state (and its single-writer lock).
func (m *Master) Close() error {
	if m == nil {
		return nil // a failed Bootstrap in a test cleanup
	}
	if m.stopPeers != nil {
		m.stopPeers()
	}
	if c, ok := m.KV.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// Lead waits until this master leads, which it must before it answers the API
// or runs a controller. waiting is called with the name of another master that
// leads. Lost says when it leads no more: it has to end then.
func (m *Master) Lead(ctx context.Context, name string, waiting func(leader string)) error {
	kv, ok := m.KV.(*store.EtcdKV)
	if !ok {
		return nil
	}
	if err := kv.Lead(ctx, name, waiting); err != nil {
		return err
	}
	m.started = time.Now() // workers reported to another master so far
	return nil
}

// Lost is closed when this master leads no more.
func (m *Master) Lost() <-chan struct{} {
	if kv, ok := m.KV.(*store.EtcdKV); ok {
		return kv.Lost()
	}
	return nil
}

// etcdDir is the embedded etcd's data directory.
func etcdDir(dataDir string) string { return filepath.Join(dataDir, "master", "etcd") }

// StoreOptions selects the control-plane store: the etcd embedded in the
// master (data in <data-dir>/master/etcd) unless EtcdEndpoints name an
// external etcd cluster.
type StoreOptions struct {
	EtcdEndpoints []string
	EtcdTLS       *tls.Config
	// Peers lets other masters join the embedded etcd. Nil: it is alone.
	Peers *EtcdPeers
}

func (o StoreOptions) etcd(dataDir string) (store.EtcdOptions, error) {
	eo := store.EtcdOptions{Dir: etcdDir(dataDir), Endpoints: o.EtcdEndpoints, TLS: o.EtcdTLS}
	if o.Peers == nil {
		if len(o.EtcdEndpoints) > 0 {
			return eo, nil
		}
		return eo, alone(dataDir)
	}
	if len(o.EtcdEndpoints) > 0 {
		return eo, errors.New("an external etcd has members of its own")
	}
	var err error
	eo.Peers, err = o.Peers.prepare(dataDir, time.Now())
	return eo, err
}

// Backup writes a verified copy of the control-plane state to w. It works
// while the master runs. The CA and tokens are backed up separately (see
// docs/setup-master.md): the CA key never goes into the state backup.
func Backup(dataDir string, w io.Writer) error { return BackupWith(dataDir, StoreOptions{}, w) }

// BackupWith is Backup for the store o selects. A running master's
// embedded etcd is read through its private socket.
func BackupWith(dataDir string, o StoreOptions, w io.Writer) error {
	kv, err := OpenAdminState(dataDir, o)
	if err != nil {
		return err
	}
	defer kv.Close()
	return kv.Backup(w)
}

// OpenAdminState opens the control-plane state for an administrative
// command on the master host, whether or not the master runs: a running
// master's embedded etcd is reached through its private socket.
func OpenAdminState(dataDir string, o StoreOptions) (*store.EtcdKV, error) {
	if len(o.EtcdEndpoints) == 0 && store.EmbeddedRunning(etcdDir(dataDir)) {
		return store.DialEmbedded(etcdDir(dataDir), "")
	}
	return openState(dataDir, o)
}

// Restore replaces the control-plane state from a backup while the master is
// stopped, and returns the new control-plane epoch.
func Restore(dataDir string, r io.Reader) (int64, error) {
	return RestoreWith(dataDir, StoreOptions{}, r)
}

// RestoreWith is Restore for the store o selects. With an external etcd
// cluster, every master must be stopped first.
func RestoreWith(dataDir string, o StoreOptions, r io.Reader) (int64, error) {
	res, err := RestoreChecked(dataDir, o, r, RestoreOptions{})
	return res.Epoch, err
}

// RestoreOptions tune a restore.
type RestoreOptions struct {
	// Force restores even when CheckRestore finds agents that cannot take
	// part safely (the operator has upgraded or stopped them).
	Force bool
	// NewHost says that the old master host is gone for good, with its system
	// worker: the one on this host may take its place.
	NewHost bool
}

// restoreLeadWait is how long a restore waits for a master that is stopping.
const restoreLeadWait = 3 * time.Second

// RestoreResult is what a restore did.
type RestoreResult struct {
	Epoch int64 // of the control plane
	// LostVolumes were on the system worker of the old host (NewHost).
	LostVolumes []string
}

// RestoreChecked validates the backup and the agents it records
// (CheckRestore), replaces the state, and starts the restore hold: workloads
// with volumes stay inactive and no volume copy is deleted until every
// worker has resynced and reported its copies (see RestoreHold).
func RestoreChecked(dataDir string, o StoreOptions, r io.Reader, ro RestoreOptions) (res RestoreResult, err error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return res, err
	}
	if problems, err := CheckRestore(bytes.NewReader(raw)); err != nil {
		return res, err
	} else if len(problems) > 0 && !ro.Force {
		return res, fmt.Errorf("%w:\n  %s\nupgrade (or stop and fence) these workers, or pass --force", ErrRestoreUnsafe, strings.Join(problems, "\n  "))
	}
	kv, err := openState(dataDir, o)
	if err != nil {
		return res, err
	}
	defer kv.Close()
	// Leading keeps masters out that share this etcd, until Close.
	ctx, cancel := context.WithTimeout(context.Background(), restoreLeadWait)
	defer cancel()
	leader := ""
	if err := kv.Lead(ctx, "kt master restore", func(l string) { leader = l }); errors.Is(err, context.DeadlineExceeded) {
		return res, fmt.Errorf("master %q runs on this etcd: stop every master first (after a crash, wait %s)", leader, store.LeaderTTL)
	} else if err != nil {
		return res, err
	}
	res.Epoch, err = kv.Import(bytes.NewReader(raw), false)
	if err != nil {
		return res, err
	}
	if err := beginRestoreHold(kv, res.Epoch, time.Now()); err != nil {
		return res, fmt.Errorf("restored, but the restore hold was not recorded: %w", err)
	}
	// A token that was used after the backup must not work again.
	if err := enroll.NewStore(kv).Clear(); err != nil {
		return res, fmt.Errorf("restored, but the enrollment tokens of the backup are still valid: %w", err)
	}
	if ro.NewHost {
		if res.LostVolumes, err = releaseSystemWorker(kv); err != nil {
			return res, fmt.Errorf("restored, but the old system worker is still registered: %w", err)
		}
	}
	return res, nil
}

// ErrRestoreUnsafe means the backup records workers that cannot take part in
// a restore safely.
var ErrRestoreUnsafe = errors.New("master: restore would be unsafe")

// CheckRestore verifies a backup (format and checksum) and lists the workers
// it records that could act on the restored state unsafely: any unfenced
// node whose agent has run must be compatible with this master and honour
// the restore hold (cluster.FeatureRestoreHold); otherwise it could start a
// workload with volumes on a stale copy before ownership is reconciled.
func CheckRestore(r io.Reader) ([]string, error) {
	snap := store.NewMemKV()
	if err := snap.Restore(r); err != nil {
		return nil, err
	}
	nodes, err := cluster.NewNodeRegistry(snap).List()
	if err != nil {
		return nil, err
	}
	var problems []string
	for _, n := range nodes {
		if n.Fenced || n.LastHeartbeat.IsZero() {
			continue
		}
		if n.AgentVersion == "" {
			problems = append(problems, fmt.Sprintf("%s: agent version unknown", n.Name))
			continue
		}
		if err := version.CheckSkew(version.Version, n.AgentVersion); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", n.Name, err))
			continue
		}
		if !n.HasFeature(cluster.FeatureRestoreHold) {
			problems = append(problems, fmt.Sprintf("%s: agent %s does not support the restore hold", n.Name, n.AgentVersion))
		}
	}
	return problems, nil
}

// openState opens the control-plane store, moving the state of a master
// that kept it in master/state.json (before etcd) into etcd on first use.
func openState(dataDir string, o StoreOptions) (*store.EtcdKV, error) {
	eo, err := o.etcd(dataDir)
	if err != nil {
		return nil, err
	}
	kv, err := store.OpenEtcd(eo)
	if errors.Is(err, store.ErrLocked) {
		return nil, fmt.Errorf("%w: stop it, or use the API", err)
	}
	if err != nil {
		return nil, err
	}
	if err := errors.Join(migrateFileState(dataDir, kv), migrateFileTokens(dataDir, kv)); err != nil {
		kv.Close()
		return nil, err
	}
	return kv, nil
}

// migrateFileState imports master/state.json into etcd once, keeping the
// control-plane epoch (workers carry on), then renames the file. It is safe
// to repeat after a crash: a marker file says an import was under way, and
// an import replaces whatever a previous attempt left.
func migrateFileState(dataDir string, kv *store.EtcdKV) error {
	path := statePath(dataDir)
	marker := path + ".migrating"
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	// A master of the previous version still running on this state would
	// keep writing to it.
	unlock, err := store.LockFile(path + ".lock")
	if err != nil {
		return fmt.Errorf("move %s into etcd: %w", path, err)
	}
	defer unlock()
	_, statErr := os.Stat(marker)
	empty, err := kv.Empty()
	if err != nil {
		return err
	}
	if !empty && statErr != nil {
		return fmt.Errorf("%s exists but etcd already holds state: move one of them aside (the file is the state from before etcd)", path)
	}
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	_, err = kv.Import(f, true)
	f.Close()
	if err != nil {
		return fmt.Errorf("move %s into etcd: %w", path, err)
	}
	if err := os.Rename(path, path+".moved-to-etcd"); err != nil {
		return err
	}
	return os.Remove(marker)
}

// migrateFileTokens moves the enrollment tokens of a master that kept them in
// master/tokens.json into the state, once.
func migrateFileTokens(dataDir string, kv store.KV) error {
	path := tokensPath(dataDir)
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var tokens []enroll.Token
	if err := json.Unmarshal(raw, &tokens); err != nil {
		return fmt.Errorf("move %s into etcd: %w", path, err)
	}
	tokens = slices.DeleteFunc(tokens, func(t enroll.Token) bool { return time.Now().After(t.ExpiresAt) })
	if err := enroll.NewStore(kv).Add(tokens); err != nil {
		return fmt.Errorf("move %s into etcd: %w", path, err)
	}
	return os.Rename(path, path+".moved-to-etcd")
}

// Bootstrap prepares the master data directory, loading the cluster CA if one
// exists or creating and persisting it otherwise, and opens the state. It is idempotent: a second call reuses the existing CA.
func Bootstrap(dataDir string) (*Master, error) { return BootstrapWith(dataDir, StoreOptions{}) }

// BootstrapWith is Bootstrap with the control-plane store o selects.
func BootstrapWith(dataDir string, o StoreOptions) (*Master, error) {
	authority, existed, err := ca.LoadFrom(pkiDir(dataDir))
	if err != nil {
		return nil, err
	}
	created := false
	if !existed && o.Peers != nil && len(o.Peers.Join) > 0 {
		return nil, fmt.Errorf("no cluster CA in %s: one of several masters needs the keys of the others (kt master keys)", pkiDir(dataDir))
	}
	if !existed {
		authority, err = ca.Generate(caCommonName)
		if err != nil {
			return nil, err
		}
		if err := authority.SaveTo(pkiDir(dataDir)); err != nil {
			return nil, err
		}
		created = true
	}
	if err := mustJoin(dataDir, o); err != nil {
		return nil, err
	}
	// The control-plane state lives in etcd: embedded in this process for a
	// single master, or an external cluster.
	kv, err := openState(dataDir, o)
	if err != nil {
		return nil, err
	}
	stopPeers := func() {}
	if o.Peers != nil {
		var ctx context.Context
		ctx, stopPeers = context.WithCancel(context.Background())
		go o.Peers.keep(ctx, dataDir)
	}
	return &Master{
		stopPeers:  stopPeers,
		started:    time.Now(),
		DataDir:    dataDir,
		CA:         authority,
		Tokens:     enroll.NewStore(kv),
		Nodes:      cluster.NewNodeRegistry(kv),
		Operations: operation.NewStore(kv),
		KV:         kv,
		CACreated:  created,
		Version:    version.Version,
		Autoscaler: hpa.New(),
		Vertical:   vertical.NewBoard(),
	}, nil
}

// IssueEnrollmentToken issues a one-time worker enrollment token valid for ttl
// and returns the token string ("id.secret"). ttl must be positive and at most
// MaxTokenTTL.
func (m *Master) IssueEnrollmentToken(ttl time.Duration) (string, error) {
	t, err := m.IssueJoinToken(ttl)
	if err != nil {
		return "", err
	}
	return t.Token, nil
}

// IssueJoinToken is IssueEnrollmentToken with the rest of what a worker needs
// to join: the fingerprint of the CA to trust and the version to install.
func (m *Master) IssueJoinToken(ttl time.Duration) (*sdk.JoinToken, error) {
	if ttl <= 0 {
		return nil, fmt.Errorf("token ttl must be positive")
	}
	if ttl > MaxTokenTTL {
		return nil, fmt.Errorf("token ttl %s exceeds maximum %s", ttl, MaxTokenTTL)
	}
	token, stored, err := m.Tokens.Issue(ttl)
	if err != nil {
		return nil, err
	}
	return &sdk.JoinToken{Token: token, ExpiresAt: stored.ExpiresAt, CASHA256: ca.Fingerprint(m.CA.Cert), Version: m.Version}, nil
}
