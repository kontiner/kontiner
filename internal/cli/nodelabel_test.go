package cli

import (
	"strings"
	"testing"
)

func TestNodeLabelCommand(t *testing.T) {
	e := startAPI(t)
	joinWorker(t, e, "w1")
	if code, _, stderr := run("context", "add", "lab", "--server", e.url, "--credentials", e.creds); code != 0 {
		t.Fatal(stderr)
	}
	for _, tc := range []struct {
		args, want string
		code       int
	}{
		{"w1", "node w1 has no labels", 0},
		{"w1 disk=ssd zone=eu/1", "labels of node w1:\n  disk=ssd\n  zone=eu/1\n", 0},
		{"w1 zone- gpu=", "labels of node w1:\n  disk=ssd\n  gpu=\n", 0},
		{"w1 --output json", `"disk": "ssd"`, 0},
		{"w1 disk", "want KEY=VALUE", 2},
		{"w1 a=1 a=2", "given twice", 2},
		{"", "kt node label NAME", 2},
	} {
		code, out, stderr := run(append([]string{"node", "label"}, strings.Fields(tc.args)...)...)
		if code != tc.code || !strings.Contains(out+stderr, tc.want) {
			t.Errorf("%q: %d %s%s", tc.args, code, out, stderr)
		}
	}
}
