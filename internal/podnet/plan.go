// Package podnet gives every instance an internal IP. The master splits the
// cluster's private range into one subnet per worker; each worker runs a
// bridge with the subnet's first address as gateway and attaches every
// instance to it with a veth pair. An instance reaches only the instances
// of its own Box (and the Services other Boxes share with it), on any worker (routes to the other workers' subnets:
// direct on the local network, IP-in-IP to workers behind a router);
// other Boxes, the host, and other networks cannot open connections to it,
// except through a Service's NodePort, which the agent proxies. The agent
// also answers DNS for the names of the asking instance's own Box and
// forwards other names to the host's resolver.
package podnet

import (
	"fmt"
	"github.com/savana-id/kontiner/internal/tenant"
	"net/netip"
	"regexp"
	"slices"
	"sort"
)

// DefaultClusterCIDR is the private range instances get addresses from.
const DefaultClusterCIDR = "10.88.0.0/16"

// SubnetBits is the size of each worker's block: /24, 253 instances.
const SubnetBits = 24

// Domain is the suffix of internal names: WORKLOAD.BOX resolves, and so
// does WORKLOAD.BOX.kontiner.internal.
const Domain = "kontiner.internal"

// NodePort range for Services of type NodePort.
const (
	NodePortMin = 30000
	NodePortMax = 32767
)

// Plan is what a worker needs to wire its instances: its own subnet, the
// routes to the other workers' subnets, the internal names, and the
// NodePorts to proxy. The master sends it with every assignment list.
type Plan struct {
	ClusterCIDR string `json:"clusterCIDR"`
	Subnet      string `json:"subnet"` // this worker's block
	Peers       []Peer `json:"peers,omitempty"`
	// Names maps WORKLOAD.BOX to the IPs of its ready instances. An
	// instance is only told the names of its own Box.
	Names map[string][]string `json:"names,omitempty"`
	// Boxes maps each Box to the IPs of all its running instances, on every
	// worker: only instances of the same Box may connect to each other.
	Boxes     map[string][]string `json:"boxes,omitempty"`
	NodePorts []NodePort          `json:"nodePorts,omitempty"`
	// UDPNodePorts are those of the Services with protocol udp. They are
	// apart, like SharedUDP, because an agent that does not know UDP would
	// open them for TCP.
	UDPNodePorts []NodePort `json:"udpNodePorts,omitempty"`
	// HostPorts are opened on this worker only, for the ingress controller
	// running here: any port, and the proxy sends a PROXY protocol header
	// so the controller sees the client's address.
	HostPorts []NodePort `json:"hostPorts,omitempty"`
	// Ingress lets the ingress controller's instances (another Box) reach
	// the Ingress backends; nil when there is no controller.
	Ingress *IngressAccess `json:"ingress,omitempty"`
	// Shared are the Services other Boxes may reach: a second exception
	// to Box isolation, at SERVICE.BOX on the Service's target port.
	Shared []SharedService `json:"shared,omitempty"`
	// SharedUDP are the shared Services with protocol udp.
	SharedUDP []SharedService `json:"sharedUDP,omitempty"`
	// Platform are IPv4 addresses or networks of the platform itself: the
	// masters, and what the operator added. Tenants reach only port 443 there.
	Platform []string `json:"platform,omitempty"`
}

// ParsePlatform reads an entry of Plan.Platform.
func ParsePlatform(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(s)
	if err != nil {
		var a netip.Addr
		if a, err = netip.ParseAddr(s); err == nil {
			p = netip.PrefixFrom(a, a.BitLen())
		}
	}
	if err != nil || !p.Addr().Is4() || p != p.Masked() {
		return netip.Prefix{}, fmt.Errorf("%q is not an IPv4 address or network, such as 203.0.113.10 or 203.0.113.0/28", s)
	}
	return p, nil
}

// AllBoxes in SharedService.Clients shares a Service with every Box.
const AllBoxes = "*"

// SharedService is a Service its Box shares with other Boxes. Instances
// of the client Boxes resolve SERVICE.BOX to Ready and may open connections
// to Port of Addresses, over TCP or, in SharedUDP, over UDP; nothing else of the Box opens up.
type SharedService struct {
	Box     string `json:"box"`
	Service string `json:"service"`
	Port    int    `json:"port"` // the target port, inside the instances
	// Clients are the Boxes allowed in, or ["*"] for every Box.
	Clients []string `json:"clients"`
	// Addresses are the workload's running instances (the firewall lets
	// clients through to them as soon as they start); Ready are the ready
	// ones, which the name resolves to.
	Addresses []string `json:"addresses"`
	Ready     []string `json:"ready"`

	udp bool // from SharedUDP
}

// Name is the internal name of the shared Service: SERVICE.BOX.
func (s SharedService) Name() string { return Name(s.Service, s.Box) }

// Allows reports whether instances of box may use the Service. Its own
// Box always may.
func (s SharedService) Allows(box string) bool {
	return box != "" && tenant.Owner(box) == tenant.Owner(s.Box) && (box == s.Box || slices.Contains(s.Clients, AllBoxes) || slices.Contains(s.Clients, box))
}

// IngressAccess is the one exception to Box isolation: Sources (the
// ingress controller's instances) may open connections to Backends
// (IP:port of the instances behind an Ingress), cluster-wide.
type IngressAccess struct {
	Sources  []string `json:"sources"`
	Backends []string `json:"backends"`
}

// Peer is another worker: its subnet is routed via its address.
type Peer struct {
	Node    string `json:"node"`
	Address string `json:"address"`
	Subnet  string `json:"subnet"`
	// Entrance is set if the ingress controller runs there with HTTPS on
	// EntrancePort: tenants reach that port, for the hostnames it serves.
	Entrance bool `json:"entrance,omitempty"`
}

// EntrancePort is where the ingress controller serves HTTPS to tenants.
const EntrancePort = 443

// NodePort is a Service opened on every worker's address (or, as a host
// port, on one worker).
type NodePort struct {
	Port    int    `json:"port"`
	Box     string `json:"box"`
	Service string `json:"service"`
	// Endpoints are IP:targetPort of the Service's ready instances.
	Endpoints []string `json:"endpoints"`
	// ProxyProtocol prefixes every forwarded connection with a PROXY
	// protocol v1 header carrying the client's address.
	ProxyProtocol bool `json:"proxyProtocol,omitempty"`
}

// Validate checks a plan before the worker acts on it: addresses must
// parse and stay inside the cluster range, so a bad plan never adds a
// route or firewall rule for someone else's network.
func (p Plan) Validate() error {
	cluster, err := netip.ParsePrefix(p.ClusterCIDR)
	if err != nil || !cluster.Addr().Is4() || cluster != cluster.Masked() {
		return fmt.Errorf("cluster range %q: want an IPv4 network like %s", p.ClusterCIDR, DefaultClusterCIDR)
	}
	inside := func(what, s string) error {
		sn, err := netip.ParsePrefix(s)
		if err != nil || sn.Bits() != SubnetBits || sn != sn.Masked() || !cluster.Contains(sn.Addr()) {
			return fmt.Errorf("%s subnet %q: want a /%d inside %s", what, s, SubnetBits, p.ClusterCIDR)
		}
		return nil
	}
	if err := inside("worker", p.Subnet); err != nil {
		return err
	}
	for _, peer := range p.Peers {
		if err := inside("peer "+peer.Node, peer.Subnet); err != nil {
			return err
		}
		if a, err := netip.ParseAddr(peer.Address); err != nil || !a.Is4() || cluster.Contains(a) {
			return fmt.Errorf("peer %s address %q: want an IPv4 host address outside %s", peer.Node, peer.Address, p.ClusterCIDR)
		}
	}
	for _, a := range p.Platform {
		if _, err := ParsePlatform(a); err != nil {
			return fmt.Errorf("platform address: %w", err)
		}
	}
	for name, ips := range p.Names {
		if !nameRE.MatchString(name) {
			return fmt.Errorf("internal name %q is not WORKLOAD.BOX", name)
		}
		for _, ip := range ips {
			if a, err := netip.ParseAddr(ip); err != nil || !cluster.Contains(a) {
				return fmt.Errorf("internal name %s: address %q is not inside %s", name, ip, p.ClusterCIDR)
			}
		}
	}
	for box, ips := range p.Boxes {
		if !labelRE.MatchString(box) {
			return fmt.Errorf("box %q is not a DNS label", box)
		}
		for _, ip := range ips {
			if a, err := netip.ParseAddr(ip); err != nil || !cluster.Contains(a) {
				return fmt.Errorf("box %s: address %q is not inside %s", box, ip, p.ClusterCIDR)
			}
		}
	}
	for _, np := range slices.Concat(p.NodePorts, p.UDPNodePorts) {
		if np.Port < NodePortMin || np.Port > NodePortMax {
			return fmt.Errorf("nodePort %d of %s/%s is outside %d-%d", np.Port, np.Box, np.Service, NodePortMin, NodePortMax)
		}
		for _, ep := range np.Endpoints {
			ap, err := netip.ParseAddrPort(ep)
			if err != nil || !cluster.Contains(ap.Addr()) {
				return fmt.Errorf("nodePort %d endpoint %q is not an address inside %s", np.Port, ep, p.ClusterCIDR)
			}
		}
	}
	for _, hp := range p.HostPorts {
		if hp.Port < 1 || hp.Port > 65535 {
			return fmt.Errorf("hostPort %d of %s/%s is not a port", hp.Port, hp.Box, hp.Service)
		}
		for _, ep := range hp.Endpoints {
			ap, err := netip.ParseAddrPort(ep)
			if err != nil || !cluster.Contains(ap.Addr()) {
				return fmt.Errorf("hostPort %d endpoint %q is not an address inside %s", hp.Port, ep, p.ClusterCIDR)
			}
		}
	}
	if in := p.Ingress; in != nil {
		for _, ip := range in.Sources {
			if a, err := netip.ParseAddr(ip); err != nil || !a.Is4() || !cluster.Contains(a) {
				return fmt.Errorf("ingress source %q is not an address inside %s", ip, p.ClusterCIDR)
			}
		}
		for _, ep := range in.Backends {
			ap, err := netip.ParseAddrPort(ep)
			if err != nil || !ap.Addr().Is4() || !cluster.Contains(ap.Addr()) || ap.Port() == 0 {
				return fmt.Errorf("ingress backend %q is not IP:port inside %s", ep, p.ClusterCIDR)
			}
		}
	}
	for _, sh := range slices.Concat(p.Shared, p.SharedUDP) {
		at := "shared service " + sh.Name()
		if !nameRE.MatchString(sh.Name()) {
			return fmt.Errorf("%s is not SERVICE.BOX", at)
		}
		if sh.Port < 1 || sh.Port > 65535 {
			return fmt.Errorf("%s: port %d is not a port", at, sh.Port)
		}
		for _, c := range sh.Clients {
			if c != AllBoxes && !labelRE.MatchString(c) {
				return fmt.Errorf("%s: client box %q is not a DNS label", at, c)
			}
		}
		for _, ip := range append(append([]string(nil), sh.Addresses...), sh.Ready...) {
			if a, err := netip.ParseAddr(ip); err != nil || !a.Is4() || !cluster.Contains(a) {
				return fmt.Errorf("%s: address %q is not inside %s", at, ip, p.ClusterCIDR)
			}
		}
	}
	return nil
}

var labelRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// nameRE is WORKLOAD.BOX: two DNS labels.
var nameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// Name is the internal name of a workload of a Box.
func Name(workload, box string) string { return workload + "." + box }

// Gateway is the bridge address of a worker subnet: its first host.
func Gateway(subnet netip.Prefix) netip.Addr { return subnet.Masked().Addr().Next() }

// hostKey is the part of a plan that changes host state (bridge, routes,
// firewall); names and NodePorts are applied without touching it.
func (p Plan) hostKey() string {
	peers := append([]Peer(nil), p.Peers...)
	for i := range peers {
		peers[i].Entrance = false // only the firewall needs it
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].Subnet < peers[j].Subnet })
	return fmt.Sprintf("%s|%s|%v", p.ClusterCIDR, p.Subnet, peers)
}

// SubnetAt returns the index-th /24 of the cluster range.
func SubnetAt(clusterCIDR string, index int) (netip.Prefix, error) {
	cluster, err := netip.ParsePrefix(clusterCIDR)
	if err != nil || !cluster.Addr().Is4() || cluster.Bits() > SubnetBits {
		return netip.Prefix{}, fmt.Errorf("cluster range %q: want IPv4 /%d or larger", clusterCIDR, SubnetBits)
	}
	if index < 0 || index >= 1<<(SubnetBits-cluster.Bits()) {
		return netip.Prefix{}, fmt.Errorf("cluster range %s has no subnet #%d (it holds %d workers)", clusterCIDR, index, 1<<(SubnetBits-cluster.Bits()))
	}
	b := cluster.Masked().Addr().As4()
	v := uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
	v += uint32(index) << (32 - SubnetBits)
	return netip.PrefixFrom(netip.AddrFrom4([4]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)}), SubnetBits), nil
}
