package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/client"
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
	fs.Func("storage", "the most storage of all volumes and instances together, such as 50Gi; none removes it", set(&ch.Storage))
	timeout := fs.Duration("timeout", 5*time.Minute, "how long to wait while a worker measures volumes without a size")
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
		fmt.Fprintln(stderr, "Usage: kt box limit NAME [--cpu CPU] [--memory MEMORY] [--storage SIZE]")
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
		deadline, told := time.Now().Add(*timeout), false
		for {
			var ae *client.APIError
			err = c.JSON(context.Background(), "PATCH", path, ch, &st)
			if !errors.As(err, &ae) || ae.Code != api.CodeMeasuring || time.Now().After(deadline) {
				break
			}
			if !told {
				fmt.Fprintln(stderr, "measuring the volumes that have no size...")
				told = true
			}
			time.Sleep(2 * time.Second)
		}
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
	line("Storage limit:", st.Storage, master.MemText(st.Needed.StorageBytes))
	for _, v := range slices.Sorted(maps.Keys(st.Volumes)) {
		fmt.Fprintf(w, "  volume %s: %s\n", v, master.MemText(st.Volumes[v]))
	}
	if len(st.UnenforcedStorage) > 0 {
		fmt.Fprintf(w, "Files outside volumes not limited until their manifest changes: %s\n", strings.Join(st.UnenforcedStorage, ", "))
	}
	if len(st.Unenforced) > 0 {
		fmt.Fprintf(w, "Without a CPU limit until their manifest changes: %s\n", strings.Join(st.Unenforced, ", "))
	}
}
