package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/savana-id/kontiner/internal/ca"
	"github.com/savana-id/kontiner/internal/master"
)

const masterKeysUsage = `Usage: copy the keys of a master to a new one, encrypted
  kt master keys request [--data-dir DIR]                          on the new master: shows a public key
  kt master keys export --to PUBLIC-KEY --out FILE [--data-dir DIR] on a master of the cluster
  kt master keys import --from FILE --ca-sha256 FINGERPRINT [--data-dir DIR] on the new master`

// runMasterKeys copies the keys that all masters of a cluster share.
func runMasterKeys(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, masterKeysUsage)
		return 2
	}
	fs := flag.NewFlagSet("kt master keys "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	usage := func() int { fmt.Fprintln(stderr, masterKeysUsage); return 2 }
	fail := func(err error) int { fmt.Fprintln(stderr, err); return 1 }
	switch args[0] {
	case "request":
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 0 {
			return usage()
		}
		pub, err := master.RequestKeys(*dataDir)
		if err != nil {
			return fail(err)
		}
		fmt.Fprintf(stdout, "public key: %s\nOn a master of the cluster, run:\n  kt master keys export --to %s --out master.keys\nwith its --data-dir. Then copy master.keys here and import it.\n", pub, pub)
	case "export":
		to := fs.String("to", "", "public key that kt master keys request shows on the new master")
		out := fs.String("out", "", "file to write")
		storeOpts := etcdFlags(fs)
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 0 || *to == "" || *out == "" {
			return usage()
		}
		so, err := storeOpts()
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		m, err := master.OpenAdmin(*dataDir, so)
		if err != nil {
			return fail(err)
		}
		defer m.Close()
		if err := writeNew(*out, func(w io.Writer) error { return m.ExportKeys(*to, w) }); err != nil {
			return fail(err)
		}
		fmt.Fprintf(stdout, "keys written to %s, encrypted for the new master only\nThere, run:\n  kt master keys import --from %s --ca-sha256 %s\nwith its --data-dir.\n",
			*out, filepath.Base(*out), ca.Fingerprint(m.CA.Cert))
	case "import":
		from := fs.String("from", "", "file from kt master keys export")
		want := fs.String("ca-sha256", "", "fingerprint of the cluster CA, as kt master keys export shows it")
		if err := fs.Parse(args[1:]); err != nil || fs.NArg() > 0 || *from == "" || *want == "" {
			return usage()
		}
		f, err := os.Open(*from)
		if err != nil {
			return fail(err)
		}
		defer f.Close()
		c, err := master.ImportKeys(*dataDir, f, *want)
		if err != nil {
			return fail(err)
		}
		fmt.Fprintf(stdout, "this master has the keys of the cluster with the CA %s\n%s can be deleted\n", ca.Fingerprint(c.Cert), *from)
	default:
		return usage()
	}
	return 0
}

// writeNew writes a private file that must not exist, and leaves none behind
// when write fails.
func writeNew(path string, write func(io.Writer) error) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(write(f), f.Sync(), f.Close()); err != nil {
		return errors.Join(err, os.Remove(path))
	}
	return nil
}
