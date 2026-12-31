package podnet

import (
	"strings"
	"testing"
)

func TestTenantFirewall(t *testing.T) {
	f := Firewall{Subnet: "10.1.1.0/24", ClusterCIDR: "10.1.0.0/16", Boxes: map[string][]string{"ktn-red--web": {"10.1.1.2"}, "shop": {"10.1.1.3"}}}
	sh := SharedService{Box: "shop", Clients: []string{AllBoxes}, Addresses: []string{"10.1.1.3"}, Port: 80}
	f.Shared = []SharedService{sh}
	if sh.Allows("ktn-red--web") {
		t.Fatal("wildcard crossed tenants")
	}
	rules := Ruleset(f)
	for _, want := range []string{"10.1.1.1 udp dport 53 accept", "tcp dport 25 drop", "169.254.0.0/16", "ip daddr @peers drop"} {
		if !strings.Contains(rules, want) {
			t.Fatal(want)
		}
	}
	if strings.Contains(rules, "shared_open") || strings.Contains(rules, "%!") {
		t.Fatal(rules)
	}
}
