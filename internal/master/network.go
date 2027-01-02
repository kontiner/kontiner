package master

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/podnet"
	"github.com/savana-id/kontiner/internal/store"
	"github.com/savana-id/kontiner/internal/tenant"
)

// The instance network: the master splits the cluster range into one /24
// per worker, names every workload WORKLOAD.BOX, and reserves a NodePort
// for each Service of type NodePort. Workers get all of it in their plan.

func subnetKey(node string) string { return "netsubnet/" + node }
func subnetIndexKey(i int) string  { return fmt.Sprintf("netsubnetidx/%05d", i) }

// nodePortKey is where the owner of a NodePort is kept. TCP and UDP can use
// the same number.
func nodePortKey(port int, udp bool) string {
	if udp {
		return udpNodePorts + strconv.Itoa(port)
	}
	return "nodeport/" + strconv.Itoa(port)
}

const udpNodePorts = "nodeport/udp/"

// ClusterCIDR is the private range instance addresses come from.
func (m *Master) ClusterCIDR() string { return podnet.DefaultClusterCIDR }

// NodeSubnet returns node's instance subnet, giving it the lowest free one
// the first time. Each subnet is claimed with a create-only write, so two
// nodes never share one.
func (m *Master) NodeSubnet(node string) (string, error) {
	if it, err := m.KV.Get(subnetKey(node)); err == nil {
		return string(it.Value), nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return "", err
	}
	taken, err := m.KV.List("netsubnetidx/")
	if err != nil {
		return "", err
	}
	for i := 0; ; i++ {
		sn, err := podnet.SubnetAt(m.ClusterCIDR(), i)
		if err != nil {
			return "", fmt.Errorf("no free worker subnet left: %w", err)
		}
		if _, ok := taken[subnetIndexKey(i)]; ok {
			continue
		}
		if _, err := m.KV.Put(subnetIndexKey(i), []byte(node), 0); errors.Is(err, store.ErrConflict) {
			continue // claimed meanwhile
		} else if err != nil {
			return "", err
		}
		if _, err := m.KV.Put(subnetKey(node), []byte(sn.String()), 0); err != nil {
			_ = m.KV.Delete(subnetIndexKey(i), -1)
			if errors.Is(err, store.ErrConflict) { // a concurrent call for this node won
				return m.NodeSubnet(node)
			}
			return "", err
		}
		return sn.String(), nil
	}
}

// SetPlatform names the addresses of the platform itself, which tenants reach
// only on port 443: extra, from the operator, and those of the masters. It
// returns them. A name that is not an IPv4 address is left out: instances have
// no IPv6, and what a DNS name stands for can change.
func (m *Master) SetPlatform(extra []string, masters []Address) []string {
	out := []string{}
	for _, a := range extra {
		if p, err := podnet.ParsePlatform(a); err == nil {
			out = append(out, p.String())
		}
	}
	for _, a := range masters {
		hosts := slices.Clone(a.Hosts)
		for _, hostport := range []string{a.API, a.Public} {
			if h, _, err := net.SplitHostPort(hostport); err == nil {
				hosts = append(hosts, h)
			}
		}
		for _, h := range hosts {
			if ip, err := netip.ParseAddr(h); err == nil && ip.Unmap().Is4() {
				out = append(out, netip.PrefixFrom(ip.Unmap(), 32).String())
			}
		}
	}
	slices.Sort(out)
	out = slices.Compact(out)
	m.platform.Store(&out)
	return out
}

// NetworkPlan is what node needs to wire its instances.
func (m *Master) NetworkPlan(node string) (podnet.Plan, error) {
	subnet, err := m.NodeSubnet(node)
	if err != nil {
		return podnet.Plan{}, err
	}
	p := podnet.Plan{ClusterCIDR: m.ClusterCIDR(), Subnet: subnet, Names: map[string][]string{}, Boxes: map[string][]string{}}
	if a := m.platform.Load(); a != nil {
		p.Platform = *a
	}
	subnets, err := m.KV.List("netsubnet/")
	if err != nil {
		return p, err
	}
	nodes, _, err := m.nodeMap()
	if err != nil {
		return p, err
	}
	for k, it := range subnets {
		name := strings.TrimPrefix(k, "netsubnet/")
		n, ok := nodes[name]
		if name == node || !ok || n.Address == "" {
			continue // a worker that never reported an address has no route yet
		}
		if a, err := netip.ParseAddr(n.Address); err != nil || !a.Is4() {
			continue
		}
		p.Peers = append(p.Peers, podnet.Peer{Node: name, Address: n.Address, Subnet: string(it.Value)})
	}
	sort.Slice(p.Peers, func(i, j int) bool { return p.Peers[i].Node < p.Peers[j].Node })

	s, err := m.snapshot()
	if err != nil {
		return p, err
	}
	for _, a := range s.all {
		if ip := s.trafficIP(a); ip != "" {
			name := podnet.Name(a.Workload, a.Box)
			p.Names[name] = append(p.Names[name], ip)
		}
		// Box membership counts every running instance, ready or not: one
		// that is starting must already reach its database.
		if ip := runningIP(a, s.nodes); ip != "" {
			p.Boxes[a.Box] = append(p.Boxes[a.Box], ip)
		}
	}
	for _, ips := range p.Names {
		sort.Strings(ips)
	}
	for _, ips := range p.Boxes {
		sort.Strings(ips)
	}
	ports, udpPorts, err := m.nodePorts()
	if err != nil {
		return p, err
	}
	for _, rec := range s.boxes {
		for _, sv := range rec.Bundle.Services {
			udp := sv.Spec.Protocol == manifest.ProtocolUDP
			port, ok := ports[rec.Name+"/"+sv.Name]
			if udp {
				port, ok = udpPorts[rec.Name+"/"+sv.Name]
			}
			if !ok || sv.Spec.Type != manifest.ServiceTypeNodePort {
				continue
			}
			np := podnet.NodePort{Port: port, Box: rec.Name, Service: sv.Name, Endpoints: m.serviceEndpoints(rec, sv, s)}
			if udp {
				p.UDPNodePorts = append(p.UDPNodePorts, np)
			} else {
				p.NodePorts = append(p.NodePorts, np)
			}
		}
	}
	sort.Slice(p.NodePorts, func(i, j int) bool { return p.NodePorts[i].Port < p.NodePorts[j].Port })
	sort.Slice(p.UDPNodePorts, func(i, j int) bool { return p.UDPNodePorts[i].Port < p.UDPNodePorts[j].Port })
	p.Shared, p.SharedUDP = sharedServices(s, false), sharedServices(s, true)
	if err := m.ingressPlan(&p, node, s); err != nil {
		return p, err
	}
	return p, nil
}

// sharedServices lists the Services with protocol udp, or the others, that are
// shared with other Boxes, by name or by their network group, and their
// instances: running ones for the firewall (a starting replica is let
// through before it is ready, as within its own Box), ready ones for DNS.
func sharedServices(s snapshot, udp bool) []podnet.SharedService {
	var out []podnet.SharedService
	groups := map[string][]string{} // the Boxes, by tenant and group
	key := func(rec BoxRecord) string { return tenant.Owner(rec.Name) + "/" + rec.Bundle.NetworkGroup }
	for _, rec := range s.boxes {
		if rec.Bundle.NetworkGroup != "" {
			groups[key(rec)] = append(groups[key(rec)], rec.Name)
		}
	}
	for _, rec := range s.boxes {
		for _, sv := range rec.Bundle.Services {
			clients := slices.Clone(sv.Spec.ShareWith)
			if !slices.Contains(clients, podnet.AllBoxes) {
				for _, b := range groups[key(rec)] {
					if b != rec.Name {
						clients = append(clients, b)
					}
				}
			}
			slices.Sort(clients)
			clients = slices.Compact(clients)
			if len(clients) == 0 || udp != (sv.Spec.Protocol == manifest.ProtocolUDP) || sv.Spec.Type == manifest.ServiceTypeHostPort {
				continue
			}
			sh := podnet.SharedService{Box: rec.Name, Service: sv.Name, Port: sv.Spec.TargetPort,
				Clients: clients, Addresses: []string{}, Ready: []string{}}
			for _, a := range s.all {
				if a.Box != rec.Name || a.Workload != sv.Spec.Workload {
					continue
				}
				if ip := runningIP(a, s.nodes); ip != "" {
					sh.Addresses = append(sh.Addresses, ip)
				}
				if ip := s.trafficIP(a); ip != "" {
					sh.Ready = append(sh.Ready, ip)
				}
			}
			sort.Strings(sh.Addresses)
			sort.Strings(sh.Ready)
			out = append(out, sh)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name() < out[j].Name() })
	return out
}

// ingressPlan adds the ingress controller's part of node's plan: its
// HostPorts, on the workers that run it, which other workers these are, and
// its way through the firewall to the Ingress backends, on every worker.
func (m *Master) ingressPlan(p *podnet.Plan, node string, s snapshot) error {
	i := slices.IndexFunc(s.boxes, func(r BoxRecord) bool { return r.Name == IngressBox })
	if i < 0 {
		return nil
	}
	rec := s.boxes[i]
	running := map[string]bool{} // nodes that open the HostPorts
	var sources []string
	for _, a := range s.all {
		if a.Box != IngressBox || a.Workload != IngressWorkload {
			continue
		}
		if ip := runningIP(a, s.nodes); ip != "" {
			sources = append(sources, ip)
		}
		if !a.Stop {
			running[a.Node] = true
		}
	}
	if slices.ContainsFunc(rec.Bundle.Services, func(sv manifest.Named[manifest.ServiceSpec]) bool {
		return sv.Spec.Type == manifest.ServiceTypeHostPort && sv.Spec.HostPort == podnet.EntrancePort
	}) {
		for i := range p.Peers {
			p.Peers[i].Entrance = running[p.Peers[i].Node]
		}
	}
	if running[node] {
		// Only the instance of this node: with that one down, the port must
		// not lead to another node, so that whoever checks it notices.
		local := s
		local.all = map[string]Assignment{}
		for id, a := range s.all {
			if a.Node == node {
				local.all[id] = a
			}
		}
		for _, sv := range rec.Bundle.Services {
			if sv.Spec.Type != manifest.ServiceTypeHostPort {
				continue
			}
			hp := podnet.NodePort{Port: sv.Spec.HostPort, Box: rec.Name, Service: sv.Name, Endpoints: m.serviceEndpoints(rec, sv, local), ProxyProtocol: true}
			p.HostPorts = append(p.HostPorts, hp)
		}
		sort.Slice(p.HostPorts, func(i, j int) bool { return p.HostPorts[i].Port < p.HostPorts[j].Port })
	}
	if len(sources) == 0 {
		return nil
	}
	backends, err := m.ingressBackends(s)
	if err != nil {
		return err
	}
	in := &podnet.IngressAccess{Sources: sources, Backends: backends}
	sort.Strings(in.Sources)
	sort.Strings(in.Backends)
	in.Backends = slices.Compact(in.Backends)
	p.Ingress = in
	return nil
}

// ingressBackends are the IP:targetPort of every running instance behind an
// Ingress. Unlike the routes, they include one that stops: it finishes the
// requests under way, and the ingress controller must see its connections
// close, or it uses them for the next instance with that address.
func (m *Master) ingressBackends(s snapshot) ([]string, error) {
	desired := map[string]BoxRecord{}
	for _, rec := range s.boxes {
		desired[rec.Name] = rec
	}
	revisions := map[string]BoxRecord{}
	out := []string{}
	for _, a := range s.all {
		ip := runningIP(a, s.nodes)
		if ip == "" || a.Job != "" {
			continue
		}
		key := fmt.Sprintf("%s@%d", a.Box, a.RevisionNum)
		own, ok := revisions[key]
		if !ok {
			var err error
			if own, err = m.BoxRevision(a.Box, a.RevisionNum); err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, err
			}
			revisions[key] = own
		}
		// The desired revision may have dropped the Ingress of an instance
		// that stops, or its whole Box is being deleted.
		recs := []BoxRecord{own}
		if rec, ok := desired[a.Box]; ok {
			if recs = []BoxRecord{rec}; a.retiring() {
				recs = append(recs, own)
			}
		}
		for _, rec := range recs {
			for _, port := range ingressPorts(rec, own, a.Workload) {
				out = append(out, netip.AddrPortFrom(netip.MustParseAddr(ip), uint16(port)).String())
			}
		}
	}
	return out, nil
}

// ingressPorts are the ports on which the Ingresses of rec reach an instance
// of workload that runs revision own.
func ingressPorts(rec, own BoxRecord, workload string) []int {
	var out []int
	for _, in := range rec.Bundle.Ingresses {
		if !slices.ContainsFunc(rec.Bundle.Services, func(sv manifest.Named[manifest.ServiceSpec]) bool {
			return sv.Name == in.Spec.Service && sv.Spec.Workload == workload
		}) {
			continue
		}
		for _, sv := range own.Bundle.Services {
			if sv.Name == in.Spec.Service && sv.Spec.TargetPort > 0 {
				out = append(out, sv.Spec.TargetPort)
			}
		}
	}
	return out
}

// serviceEndpoints are the IP:targetPort of the Service's ready instances of
// any revision, as for an Ingress: old replicas keep serving during a
// rollout, each on the target port of its own revision.
func (m *Master) serviceEndpoints(rec BoxRecord, sv manifest.Named[manifest.ServiceSpec], s snapshot) []string {
	ports := map[int64]int{} // target port by revision; 0 if it had no such Service
	out := []string{}
	for _, a := range s.all {
		if a.Box != rec.Name || a.Workload != sv.Spec.Workload || a.Job != "" {
			continue
		}
		ip := s.trafficIP(a)
		if ip == "" {
			continue
		}
		port := sv.Spec.TargetPort
		if !rec.current(a) {
			p, ok := ports[a.RevisionNum]
			if !ok {
				old, _ := m.BoxRevision(rec.Name, a.RevisionNum)
				for _, o := range old.Bundle.Services {
					if o.Name == sv.Name {
						p = o.Spec.TargetPort
					}
				}
				ports[a.RevisionNum] = p
			}
			port = p
		}
		if port > 0 {
			out = append(out, netip.AddrPortFrom(netip.MustParseAddr(ip), uint16(port)).String())
		}
	}
	sort.Strings(out)
	return out
}

// instanceIP is the internal address of a ready, running instance that a
// name or Service may send traffic to, or "".
func instanceIP(a Assignment, nodes map[string]cluster.Node) string {
	if a.Stop || !ready(a, nodes) {
		return ""
	}
	st := trusted(a, nodes)
	if st == nil || st.IP == "" {
		return ""
	}
	if _, err := netip.ParseAddr(st.IP); err != nil {
		return ""
	}
	return st.IP
}

// runningIP is the internal address of an instance that has not finished, or
// "". One that is stopping still finishes its work.
func runningIP(a Assignment, nodes map[string]cluster.Node) string {
	st := trusted(a, nodes)
	if st == nil || st.IP == "" || st.Phase.Terminal() {
		return ""
	}
	if _, err := netip.ParseAddr(st.IP); err != nil {
		return ""
	}
	return st.IP
}

// nodePorts maps "box/service" to its reserved NodePort, for TCP and UDP.
func (m *Master) nodePorts() (tcp, udp map[string]int, err error) {
	items, err := m.KV.List("nodeport/")
	if err != nil {
		return nil, nil, err
	}
	tcp, udp = map[string]int{}, map[string]int{}
	for k, it := range items {
		of, number := tcp, strings.TrimPrefix(k, "nodeport/")
		if n, ok := strings.CutPrefix(k, udpNodePorts); ok {
			of, number = udp, n
		}
		if port, err := strconv.Atoi(number); err == nil {
			of[string(it.Value)] = port
		}
	}
	return tcp, udp, nil
}

// reserveNodePorts gives every NodePort Service of rec its port (the one in
// the manifest, else the one it has, else the lowest free) and frees the
// ports of the Box's Services that are gone or no longer NodePort. It
// returns a failure when a requested port belongs to another Service.
func (m *Master) reserveNodePorts(rec BoxRecord) (string, error) {
	tcp, udp, err := m.nodePorts()
	if err != nil {
		return "", err
	}
	keep := map[string]bool{} // keys of the store
	var failures []string
	for _, x := range []struct {
		udp   bool
		ports map[string]int
	}{{false, tcp}, {true, udp}} {
		failed, err := m.reservePorts(rec, x.udp, x.ports, keep)
		if err != nil {
			return "", err
		}
		failures = append(failures, failed...)
	}
	if err := m.releaseNodePorts(rec.Name, keep); err != nil {
		return "", err
	}
	return strings.Join(failures, "; "), nil
}

// reservePorts does so for the Services of one protocol, and adds to keep what
// they own.
func (m *Master) reservePorts(rec BoxRecord, udp bool, ports map[string]int, keep map[string]bool) ([]string, error) {
	owner := map[int]string{}
	for svc, port := range ports {
		owner[port] = svc
	}
	var failures []string
	for _, sv := range rec.Bundle.Services {
		if sv.Spec.Type != manifest.ServiceTypeNodePort || udp != (sv.Spec.Protocol == manifest.ProtocolUDP) {
			continue
		}
		key := rec.Name + "/" + sv.Name
		have, has := ports[key]
		want := sv.Spec.NodePort
		// Until it has another, it keeps the one it has.
		if has {
			keep[nodePortKey(have, udp)] = true
		}
		switch {
		case has && (want == 0 || want == have):
			continue
		case want != 0:
			if o := owner[want]; o != "" && o != key {
				failures = append(failures, fmt.Sprintf("Service/%s: nodePort %d is used by Service %s", sv.Name, want, o))
				continue
			}
			if _, err := m.KV.Put(nodePortKey(want, udp), []byte(key), 0); err != nil {
				if errors.Is(err, store.ErrConflict) {
					failures = append(failures, fmt.Sprintf("Service/%s: nodePort %d was just taken", sv.Name, want))
					continue
				}
				return nil, err
			}
			owner[want] = key
			delete(keep, nodePortKey(have, udp))
			keep[nodePortKey(want, udp)] = true
		default:
			port, err := m.claimFreeNodePort(key, owner, udp)
			if err != nil {
				failures = append(failures, fmt.Sprintf("Service/%s: %v", sv.Name, err))
				continue
			}
			owner[port] = key
			keep[nodePortKey(port, udp)] = true
		}
	}
	return failures, nil
}

func (m *Master) claimFreeNodePort(key string, owner map[int]string, udp bool) (int, error) {
	for port := podnet.NodePortMin; port <= podnet.NodePortMax; port++ {
		if owner[port] != "" {
			continue
		}
		if _, err := m.KV.Put(nodePortKey(port, udp), []byte(key), 0); err == nil {
			return port, nil
		} else if !errors.Is(err, store.ErrConflict) {
			return 0, err
		}
	}
	return 0, fmt.Errorf("no free nodePort in %d-%d", podnet.NodePortMin, podnet.NodePortMax)
}

// releaseNodePorts frees the NodePorts of box whose keys are not in keep.
func (m *Master) releaseNodePorts(box string, keep map[string]bool) error {
	items, err := m.KV.List("nodeport/")
	if err != nil {
		return err
	}
	for k, it := range items {
		if strings.HasPrefix(string(it.Value), box+"/") && !keep[k] {
			if err := m.KV.Delete(k, it.Revision); err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, store.ErrConflict) {
				return err
			}
		}
	}
	return nil
}
