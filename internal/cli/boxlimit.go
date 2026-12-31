package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/savana-id/kontiner/internal/deploy"
	"github.com/savana-id/kontiner/internal/master"
)

// runBoxLimit shows the limits of a Box, after changing the ones given.
func runBoxLimit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt box limit", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ch master.BoxLimitsChange
	set := func(to **string) func(string) error {
		return func(v string) error {
			if v == "" {
				return fmt.Errorf("give a quantity, or none to remove the limit")
			}
			if v == "none" {
				v = ""
			}
			*to = &v
			return nil
		}
	}
	fs.Func("cpu", "the most CPU of all workloads together, such as 4 or 500m; none removes it", set(&ch.CPU))
	fs.Func("memory", "the most memory of all workloads together, such as 8Gi; none removes it", set(&ch.Memory))
	output := outputFlag(fs, "text")
	o := connFlags(fs)
	name, err := parseWithName(fs, args)
	if err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		fmt.Fprintf(stderr, "kt box limit: %v\n", err)
		return deploy.ExitInvalid
	}
	if name == "" {
		fmt.Fprintln(stderr, "Usage: kt box limit NAME [--cpu CPU] [--memory MEMORY]")
		return deploy.ExitInvalid
	}
	if !checkOutput(*output, stderr) {
		return deploy.ExitInvalid
	}
	c, code := connect(o, stderr)
	if c == nil {
		return code
	}
	path := "/api/v1/boxes/" + url.PathEscape(name) + "/limits"
	var st master.BoxLimitsStatus
	if ch == (master.BoxLimitsChange{}) {
		err = c.JSON(context.Background(), "GET", path, nil, &st)
	} else {
		err = c.JSON(context.Background(), "PATCH", path, ch, &st)
	}
	if err != nil {
		return apiExit(err, stderr)
	}
	if structured(*output) {
		printData(stdout, *output, st)
		return 0
	}
	printBoxLimits(stdout, st)
	return 0
}

func printBoxLimits(w io.Writer, st master.BoxLimitsStatus) {
	line := func(name, limit, needed string) {
		if limit == "" {
			limit = "none"
		}
		fmt.Fprintf(w, "%-18s%s (needs %s)\n", name, limit, needed)
	}
	line("CPU limit:", st.CPU, master.CPUText(st.Needed.CPUMillis))
	line("Memory limit:", st.Memory, master.MemText(st.Needed.MemBytes))
	if len(st.Unenforced) > 0 {
		fmt.Fprintf(w, "Without a CPU limit until their manifest changes: %s\n", strings.Join(st.Unenforced, ", "))
	}
}
