package master

import (
	"errors"
	"fmt"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/version"
)

// systemWorkerKey holds the digest of the key that the system worker enrolled
// with.
const systemWorkerKey = "system-worker-enrollment-key"

// releaseSystemWorker lets the system worker of a new master host enroll in a
// restored state, in place of the one that was lost with the old host. It
// returns the volumes that the lost one held.
func releaseSystemWorker(kv store.KV) ([]string, error) {
	n, err := cluster.NewNodeRegistry(kv).Reset(cluster.SystemWorkerName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := kv.Delete(systemWorkerKey, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	return n.Volumes, nil
}

// EnrollSystemWorker uses local access to the CA and the running master's
// store. Public enrollment tokens cannot register the dedicated worker name.
func (m *Master) EnrollSystemWorker(opts StoreOptions, csr []byte, node cluster.Node) ([]byte, error) {
	name, err := ca.VerifyCSR(csr)
	if err != nil {
		return nil, err
	}
	if name != cluster.SystemWorkerName {
		return nil, errors.New("invalid system worker CSR name")
	}
	if err := version.CheckSkew(m.Version, node.AgentVersion); err != nil {
		return nil, err
	}
	digest, err := csrKeyDigest(csr)
	if err != nil {
		return nil, err
	}
	var kv *store.EtcdKV
	if len(opts.EtcdEndpoints) == 0 {
		kv, err = store.DialEmbedded(etcdDir(m.DataDir), "")
	} else {
		var eo store.EtcdOptions
		if eo, err = opts.etcd(m.DataDir); err == nil {
			kv, err = store.OpenEtcd(eo)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("connect to master store: %w", err)
	}
	defer kv.Close()
	nodes := cluster.NewNodeRegistry(kv)
	existing, err := nodes.Get(name)
	if err == nil {
		if !existing.SystemWorker || !existing.LastHeartbeat.IsZero() || existing.Fenced {
			return nil, errors.New("system worker already registered; retain its original worker data directory (on a new master host, restore with kt master restore --new-host)")
		}
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	// Reserve the key before registering the node. A retry after an interrupted
	// bootstrap may finish with the same key, never with a different one.
	if _, err := kv.Put(systemWorkerKey, []byte(digest), 0); errors.Is(err, store.ErrConflict) {
		bound, err := kv.Get(systemWorkerKey)
		if err != nil {
			return nil, err
		}
		if string(bound.Value) != digest {
			return nil, errors.New("system worker enrollment is bound to a different key; retain its original worker data directory")
		}
	} else if err != nil {
		return nil, err
	}
	if existing.Name == "" {
		node.Name, node.SystemWorker = name, true
		if err := nodes.Register(node); err != nil {
			return nil, err
		}
	}
	return m.CA.SignClientCSR(csr)
}
