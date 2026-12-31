package store

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver/api/v3client"
)

// The embedded etcd of a master can become one of several. The first one gets
// an address for the others. Each further one is put on the list of members
// first (AddMember), as a learner: it receives everything but has no vote, so
// one that never starts does not stop the others. When it has caught up it
// makes itself a full member.

// PeerOptions are for an embedded etcd that other members can reach. They talk
// to each other over mutual TLS.
type PeerOptions struct {
	Name    string // this member's
	Address string // host:port at which the others reach it
	// Join is name -> host:port of the members of the cluster to join. Empty: a
	// new one, with this member only. It counts only while the data directory
	// is empty.
	Join map[string]string
	// CertFile holds this member's certificate and its key, in one file so
	// that both are replaced at once. etcd reads it at every handshake.
	CertFile string
	// CAFile is the CA of the members. It must sign nothing else: whoever has
	// a certificate of it can read and change the whole state.
	CAFile string
}

// CheckMember reports whether name and address can be those of a member.
func CheckMember(name, address string) error {
	if name == "" || strings.ContainsAny(name, "=, \t\n") {
		return fmt.Errorf("etcd member name %q: want a word without = and ,", name)
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" || strings.ContainsAny(address, "=,/ ") {
		return fmt.Errorf("etcd member %s: address %q must be host:port, as the other masters reach it", name, address)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return fmt.Errorf("etcd member %s: %s is no address that other masters can reach", name, host)
	}
	return nil
}

func peerURL(address string) url.URL { return url.URL{Scheme: "https", Host: address} }

func (p *PeerOptions) configure(cfg *embed.Config) error {
	if p.CertFile == "" || p.CAFile == "" {
		return errors.New("store: etcd members need a certificate and a CA")
	}
	if err := CheckMember(p.Name, p.Address); err != nil {
		return err
	}
	all := []string{p.Name + "=https://" + p.Address}
	for name, addr := range p.Join {
		if err := CheckMember(name, addr); err != nil {
			return err
		}
		if name == p.Name || addr == p.Address {
			return fmt.Errorf("etcd member %s=%s is both this one and one to join", name, addr)
		}
		all = append(all, name+"=https://"+addr)
	}
	slices.Sort(all)
	// Listen on this address only, unless it is a name.
	listen := p.Address
	if host, port, _ := net.SplitHostPort(p.Address); net.ParseIP(host) == nil {
		listen = net.JoinHostPort("0.0.0.0", port)
	}
	cfg.Name = p.Name
	cfg.TickMs, cfg.ElectionMs = 100, 1000 // etcd's own: there is a network between them
	cfg.ListenPeerUrls = []url.URL{peerURL(listen)}
	cfg.AdvertisePeerUrls = []url.URL{peerURL(p.Address)}
	cfg.InitialCluster, cfg.InitialClusterToken = strings.Join(all, ","), "kontiner"
	if len(p.Join) > 0 {
		cfg.ClusterState = embed.ClusterStateFlagExisting
	}
	cfg.PeerTLSInfo = transport.TLSInfo{CertFile: p.CertFile, KeyFile: p.CertFile, TrustedCAFile: p.CAFile,
		ClientCertAuth: true, MinVersion: tls.VersionTLS13,
		// By default a member is turned away when it connects from another
		// address than its certificate names, such as a second one of its
		// host. The CA already says who is a member.
		SkipClientSANVerify: true}
	return nil
}

// joinWait is how long a new member may take to receive the state.
const joinWait = 2 * time.Minute

// settle brings the list of members in line with this one: its address, which
// was none or another one before, and its vote.
func (e *EtcdKV) settle(address string) error {
	id, want := uint64(e.embedded.Server.MemberID()), peerURL(address)
	ctx, cancel := context.WithTimeout(context.Background(), joinWait)
	defer cancel()
	self := e.embedded.Server.Cluster().Member(e.embedded.Server.MemberID())
	if self == nil {
		return errors.New("store: this etcd is not on the list of members")
	}
	if !slices.Equal(self.PeerURLs, []string{want.String()}) {
		if _, err := e.client.MemberUpdate(ctx, id, []string{want.String()}); err != nil {
			return fmt.Errorf("%w: tell the other members the address %s: %v", ErrEtcdUnavailable, address, err)
		}
	}
	for self.IsLearner {
		_, err := e.client.MemberPromote(ctx, id)
		if err == nil {
			break
		}
		if m := e.embedded.Server.Cluster().Member(e.embedded.Server.MemberID()); m != nil && !m.IsLearner {
			break // an earlier try went through after all
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: become a full member: %v", ErrEtcdUnavailable, err)
		case <-e.embedded.Server.StopNotify():
			return fmt.Errorf("%w: the embedded etcd stopped", ErrEtcdUnavailable)
		case <-time.After(300 * time.Millisecond):
		}
	}
	return nil
}

// Member is one of the etcd members.
type Member struct {
	ID      uint64
	Name    string // empty until it has started once
	Address string // empty for one that no other can reach
	Voting  bool   // false while it catches up
	Self    bool   // the one that was asked
}

// Members lists the etcd members, by name.
func (e *EtcdKV) Members() ([]Member, error) {
	ctx, cancel := e.ctx()
	defer cancel()
	r, err := e.client.MemberList(ctx)
	if err != nil {
		return nil, wrap(err)
	}
	var out []Member
	for _, m := range r.Members {
		n := Member{ID: m.ID, Name: m.Name, Voting: !m.IsLearner, Self: m.ID == r.Header.MemberId}
		if len(m.PeerURLs) > 0 {
			n.Address, _ = strings.CutPrefix(m.PeerURLs[0], "https://")
			if strings.HasPrefix(n.Address, "http://") {
				n.Address = ""
			}
		}
		out = append(out, n)
	}
	slices.SortFunc(out, func(a, b Member) int { return strings.Compare(a.Name+"\x00"+a.Address, b.Name+"\x00"+b.Address) })
	return out, nil
}

// AddMember puts a member on the list that is to join, and returns the ones
// that were there.
func (e *EtcdKV) AddMember(name, address string) ([]Member, error) {
	if err := CheckMember(name, address); err != nil {
		return nil, err
	}
	ms, err := e.Members()
	if err != nil {
		return nil, err
	}
	for _, m := range ms {
		switch {
		case m.Address == address && m.Name == "":
			// Asked again before it started.
			return slices.DeleteFunc(ms, func(o Member) bool { return o.ID == m.ID }), nil
		case m.Name == name || m.Address == address:
			return nil, fmt.Errorf("master %s (%s) is a member already: remove it first if its data is gone", m.Name, m.Address)
		case m.Address == "":
			return nil, errors.New("this master has no address for others yet: start it with --etcd-name and --etcd-address first")
		case !m.Voting && m.Name != "":
			return nil, fmt.Errorf("master %s is still catching up: try again in a moment", m.Name)
		case !m.Voting:
			return nil, fmt.Errorf("the master at %s was added and has not joined yet: start it first, or remove it", m.Address)
		}
	}
	u := peerURL(address)
	return ms, change(func(ctx context.Context) error {
		_, err := e.client.MemberAddAsLearner(ctx, []string{u.String()})
		return err
	})
}

// RemoveMember takes a member off the list, by its name or address.
func (e *EtcdKV) RemoveMember(who string) (Member, error) {
	ms, err := e.Members()
	if err != nil {
		return Member{}, err
	}
	i := slices.IndexFunc(ms, func(m Member) bool { return who != "" && (m.Name == who || m.Address == who) })
	if i < 0 {
		return Member{}, fmt.Errorf("%w: no master %q among the members", ErrNotFound, who)
	}
	if ms[i].Self {
		return Member{}, errors.New("this is the master that you ask: remove it on another one")
	}
	if err := change(func(ctx context.Context) error {
		_, err := e.client.MemberRemove(ctx, ms[i].ID)
		return err
	}); err != nil || ms[i].Name == "" {
		return ms[i], err
	}
	return ms[i], e.forget(ms[i].Name)
}

// changeWait is longer than the 5 seconds for which etcd wants all members to
// be connected before it changes their list.
const changeWait = 12 * time.Second

func change(do func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), changeWait)
	defer cancel()
	for {
		err := do(ctx)
		if err == nil || !strings.Contains(err.Error(), "unhealthy cluster") {
			return wrap(err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: the members change only while enough of them are connected (kt master member list)", ErrEtcdUnavailable)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Leader is the name of the master that leads, "" for none.
func (e *EtcdKV) Leader() (string, error) {
	ctx, cancel := e.ctx()
	defer cancel()
	return e.LeaderOf(ctx)
}

// LeaderOf is Leader with the caller's ctx.
func (e *EtcdKV) LeaderOf(ctx context.Context) (string, error) {
	r, err := e.client.Get(ctx, leaderPrefix(e.prefix)+"/", clientv3.WithFirstCreate()...)
	if err != nil || len(r.Kvs) == 0 {
		return "", wrap(err)
	}
	return string(r.Kvs[0].Value), nil
}

// ResetMembers makes the stopped etcd in dir the only member of a new cluster,
// with the data that it has.
func ResetMembers(dir string) error {
	unlock, err := lockFile(dir + ".lock")
	if err != nil {
		return err
	}
	defer unlock()
	srv, err := startEmbedded(dir, nil, true)
	if err != nil {
		return err
	}
	defer srv.Close()
	c := v3client.New(srv.Server)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), changeWait)
	defer cancel()
	// Nobody reaches it any more.
	_, err = c.MemberUpdate(ctx, uint64(srv.Server.MemberID()), []string{noPeerURL})
	return wrap(err)
}
