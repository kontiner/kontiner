package cli

import (
	"os"
	"strings"
	"testing"
)

// On a computer that is not the master, a command that needs the master's
// files says where to run it, and does not send anyone to make a new cluster.
func TestMasterCommandsOnAnotherHost(t *testing.T) {
	for _, args := range [][]string{
		{"node", "token", "create"},
		{"master", "user", "create", "alice", "--out", t.TempDir()},
	} {
		dir := t.TempDir()
		code, _, errOut := runCLI(t, append(args, "--data-dir", dir)...)
		if code != 1 || !strings.Contains(errOut, "Run it on the master host") {
			t.Errorf("kt %s: %d %s", strings.Join(args, " "), code, errOut)
		}
		if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
			t.Errorf("kt %s left files behind: %v %v", strings.Join(args, " "), left, err)
		}
	}
}
