package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/cluster"
)

func runNodeLabel(args []string, stdout, stderr io.Writer) int {
	var words []string
	for len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		words, args = append(words, args[0]), args[1:]
	}
	fs := flag.NewFlagSet("kt node label", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "text", "text or json")
	o := connFlags(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if len(words) == 0 || fs.NArg() > 0 {
		fmt.Fprintln(stderr, nodeOpsUsage)
		return 2
	}
	name, req := words[0], api.NodeLabelsRequest{Set: map[string]string{}}
	for _, w := range words[1:] {
		if k, v, ok := strings.Cut(w, "="); ok {
			if _, twice := req.Set[k]; twice {
				fmt.Fprintf(stderr, "label %s is given twice\n", k)
				return 2
			}
			req.Set[k] = v
		} else if k, ok := strings.CutSuffix(w, "-"); ok {
			req.Remove = append(req.Remove, k)
		} else {
			fmt.Fprintf(stderr, "%q: want KEY=VALUE to set a label, or KEY- to remove one\n", w)
			return 2
		}
	}
	c, code := connect(o, stderr)
	if c == nil {
		return code
	}
	path := "/api/v1/nodes/" + url.PathEscape(name)
	var n cluster.Node
	var err error
	if len(words) == 1 {
		err = c.JSON(context.Background(), "GET", path, nil, &n)
	} else {
		err = c.JSON(context.Background(), "PATCH", path+"/labels", req, &n)
	}
	if err != nil {
		return apiExit(err, stderr)
	}
	if *output == "json" {
		printJSON(stdout, n)
		return 0
	}
	if len(n.Labels) == 0 {
		fmt.Fprintf(stdout, "node %s has no labels\n", n.Name)
		return 0
	}
	fmt.Fprintf(stdout, "labels of node %s:\n", n.Name)
	for _, k := range slices.Sorted(maps.Keys(n.Labels)) {
		fmt.Fprintf(stdout, "  %s=%s\n", k, n.Labels[k])
	}
	return 0
}
