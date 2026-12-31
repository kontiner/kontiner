package cli

import (
	"cmp"
	"context"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/savana-id/kontiner/internal/master"
	"github.com/savana-id/kontiner/internal/store"
)

const masterMemberUsage = `Usage: the masters whose embedded etcds form a cluster. Run on the host of a running master
  kt master member list [--data-dir DIR]
  kt master member add NAME --address HOST:PORT [--data-dir DIR]   shows how to start the new one
  kt master member remove NAME|HOST:PORT [--data-dir DIR]
  kt master member reset --others-are-gone [--data-dir DIR]        on a stopped master: go on with this one alone`

func runMasterMember(args []string, stdout, stderr io.Writer) int {
	usage := func() int { fmt.Fprintln(stderr, masterMemberUsage); return 2 }
	fail := func(err error) int { fmt.Fprintln(stderr, err); return 1 }
	if len(args) == 0 {
		return usage()
	}
	verb, args := args[0], args[1:]
	who := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		who, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet("kt master member "+verb, flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "/var/lib/kontiner", "master data directory")
	address, gone := new(string), new(bool)
	switch verb {
	case "add":
		address = fs.String("address", "", "host:port at which the other masters reach the etcd of the new one")
	case "reset":
		gone = fs.Bool("others-are-gone", false, "the other masters are off for good, or are set up anew")
	case "list", "remove":
	default:
		return usage()
	}
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 || (who != "") != (verb == "add" || verb == "remove") || verb == "add" && *address == "" {
		return usage()
	}
	if verb == "reset" {
		if !*gone {
			fmt.Fprintln(stderr, "Other masters that still run would go on as another cluster, and both would place instances. Stop them for good, then pass --others-are-gone.")
			return 2
		}
		if err := master.ResetMembers(*dataDir); err != nil {
			return fail(err)
		}
		fmt.Fprintln(stdout, "this master is the only one now, with the state that it has. Another one that comes back needs an empty data directory, and kt master member add")
		return 0
	}
	kv, err := master.OpenAdminState(*dataDir, master.StoreOptions{})
	if err != nil {
		return fail(err)
	}
	defer kv.Close()
	switch verb {
	case "add":
		ms, err := kv.AddMember(who, *address)
		if err != nil {
			return fail(err)
		}
		var join []string
		for _, m := range ms {
			join = append(join, m.Name+"="+m.Address)
		}
		fmt.Fprintf(stdout, "%s may join. It needs the keys of this master first (kt master keys). Then start it with:\n  kt master serve --etcd-name %s --etcd-address %s --etcd-join %s\nand its other options.\n",
			who, who, *address, strings.Join(join, ","))
		if n := len(ms) + 1; n%2 == 0 {
			fmt.Fprintf(stdout, "With %d masters no more of them may fail than with %d. Add another one.\n", n, n-1)
		}
	case "remove":
		m, err := kv.RemoveMember(who)
		if err != nil {
			return fail(err)
		}
		fmt.Fprintf(stdout, "%s (%s) is no member any more. To join again it needs an empty data directory\n", cmp.Or(m.Name, "a master that never started"), m.Address)
	case "list":
		return listMembers(kv, stdout, stderr)
	}
	return 0
}

func listMembers(kv *store.EtcdKV, stdout, stderr io.Writer) int {
	ms, err := kv.Members()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	leader, err := kv.Leader()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	as, err := master.Addresses(ctx, kv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	api := map[string]string{}
	for _, a := range as {
		api[a.Name] = a.API
	}
	w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "NAME\tAPI ADDRESS\tETCD ADDRESS\tSTATE")
	for _, m := range ms {
		state := "Member"
		switch {
		case m.Name == "":
			state = "Added, not started"
		case !m.Voting:
			state = "Catching up"
		case m.Name == leader || len(ms) == 1:
			state = "Leads"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", cmp.Or(m.Name, "-"), cmp.Or(api[m.Name], "-"), cmp.Or(m.Address, "-"), state)
	}
	return 0
}
