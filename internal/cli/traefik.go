package cli

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/savana-id/kontiner/internal/api"
	"github.com/savana-id/kontiner/internal/client"
	"github.com/savana-id/kontiner/internal/cluster"
	"github.com/savana-id/kontiner/internal/deploy"
	"github.com/savana-id/kontiner/internal/manifest"
	"github.com/savana-id/kontiner/internal/traefik"
)

func runSetupTraefik(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("kt setup traefik", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, `Usage: kt setup traefik [--master-url https://HOST:PORT] [--http-port 80] [--https-port 443]

Installs or upgrades the cluster's ingress controller: Traefik, in the system
Box "traefik", on the master's own worker (master-worker-node) when the cluster
has one, and on each node marked with kt node ingress. Each serves every
Ingress of every Box on the HTTP and HTTPS ports of its node's address; routes and certificates (the tlsRef
Secret's tls.crt and tls.key) follow the Ingress objects with no restart.
Safe to re-run: the Traefik identity is kept, and an unchanged Box restarts
nothing.

`)
		fs.PrintDefaults()
	}
	masterURL := fs.String("master-url", "", "API address instances can reach, for Traefik to read its routes (default: the context's server unless it is loopback)")
	httpPort := fs.Int("http-port", 0, "host port for HTTP (default 80, or the port of an earlier install)")
	httpsPort := fs.Int("https-port", 0, "host port for HTTPS (default 443, or the port of an earlier install)")
	timeout := fs.Duration("timeout", 10*time.Minute, "stop waiting after this long (the rollout keeps going)")
	printOnly := fs.Bool("print", false, "print the generated manifest instead of applying it")
	o := connFlags(fs)
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return deploy.ExitInvalid
	}
	if fs.NArg() != 0 {
		fs.Usage()
		return deploy.ExitInvalid
	}
	r, err := o.Resolve()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return deploy.ExitUnreachable
	}
	c, err := client.New(r)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return deploy.ExitUnreachable
	}
	ctx := context.Background()

	opts := traefik.Options{MasterURL: *masterURL, HTTPPort: *httpPort, HTTPSPort: *httpsPort}
	if opts.MasterURL == "" {
		if loopback(r.Server) {
			fmt.Fprintf(stderr, "the API server %s is a loopback address that Traefik cannot reach: pass --master-url https://HOST:PORT with an address in the master certificate\n", r.Server)
			return deploy.ExitInvalid
		}
		opts.MasterURL = r.Server
	}

	// Reuse what an earlier run set up: same identity, same ports.
	var current struct {
		Bundle *manifest.Bundle `json:"bundle"`
	}
	err = c.JSON(ctx, "GET", "/api/v1/boxes/"+traefik.Box, nil, &current)
	var ae *client.APIError
	switch {
	case err == nil:
	case errors.As(err, &ae) && ae.Status == http.StatusNotFound:
	default:
		return apiExit(err, stderr)
	}
	if current.Bundle != nil {
		b := *current.Bundle
		if cert := traefik.FileContent(b, traefik.CertFile); validFor(cert) > renewBefore {
			opts.CA, opts.Cert, opts.Key = traefik.FileContent(b, traefik.CAFile), cert, traefik.FileContent(b, traefik.KeyFile)
		}
		for _, w := range b.Workloads {
			if w.Name == traefik.Workload {
				opts.Replicas = w.Spec.Replicas // the master keeps the number
			}
		}
		h, hs := traefik.HostPorts(b)
		if opts.HTTPPort == 0 {
			opts.HTTPPort = h
		}
		if opts.HTTPSPort == 0 {
			opts.HTTPSPort = hs
		}
	}
	if opts.Cert == "" {
		var creds api.MonitoringCredentials
		if err := c.JSON(ctx, "POST", "/api/v1/ingress/credentials", nil, &creds); err != nil {
			return apiExit(err, stderr)
		}
		opts.CA, opts.Cert, opts.Key = creds.CA, creds.Certificate, creds.Key
	}
	nodes := ingressNodes(ctx, c)
	if opts.Replicas == 0 {
		opts.Replicas = len(nodes)
	}
	raw, err := traefik.Manifest(opts)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return deploy.ExitInvalid
	}
	if *printOnly {
		_, _ = stdout.Write(raw)
		return 0
	}

	hdr := http.Header{"Content-Type": {"application/yaml"}, "Idempotency-Key": {newKey()}}
	var res applyResponse
	if err := c.Do(ctx, "POST", "/api/v1/apply", hdr, bytes.NewReader(raw), &res); err != nil {
		return apiExit(err, stderr)
	}
	change := "no changes"
	if res.Changed {
		change = fmt.Sprintf("revision %d recorded", res.Revision)
	}
	fmt.Fprintf(stdout, "box %s: %s; operation %s %s\n", res.Box, change, res.OperationID, res.Phase)
	fmt.Fprintln(stdout, "pulling the Traefik image can take a minute on first install")
	if code := waitFor(ctx, c, res.Result, *timeout, "text", stdout, stderr); code != deploy.ExitSucceeded {
		return code
	}
	printTraefikAccess(nodes, opts, stdout)
	return 0
}

// ingressNodes are the addresses of the nodes for Traefik that can take it.
func ingressNodes(ctx context.Context, c *client.Client) (out []string) {
	var nodes struct {
		Items []cluster.Node `json:"items"`
	}
	if c.JSON(ctx, "GET", "/api/v1/nodes", nil, &nodes) != nil {
		return nil
	}
	for _, n := range nodes.Items {
		if n.Address != "" && (n.SystemWorker || n.Name == cluster.SystemWorkerName || n.Ingress && n.Schedulable()) {
			out = append(out, n.Address)
		}
	}
	return out
}

// printTraefikAccess tells where Ingress hosts must point: the workers that
// run Traefik.
func printTraefikAccess(addrs []string, opts traefik.Options, stdout io.Writer) {
	if opts.HTTPPort == 0 {
		opts.HTTPPort = traefik.DefaultHTTPPort
	}
	if opts.HTTPSPort == 0 {
		opts.HTTPSPort = traefik.DefaultHTTPSPort
	}
	if len(addrs) == 0 {
		addrs = []string{"WORKER-ADDRESS"}
	}
	fmt.Fprintln(stdout)
	fmt.Fprintln(stdout, "Traefik serves every Ingress:")
	for _, addr := range addrs {
		fmt.Fprintf(stdout, "  http://%s\n", net.JoinHostPort(addr, strconv.Itoa(opts.HTTPPort)))
		fmt.Fprintf(stdout, "  https://%s\n", net.JoinHostPort(addr, strconv.Itoa(opts.HTTPSPort)))
	}
	where := "that address"
	if len(addrs) > 1 {
		where = "those addresses, or at one that moves between the nodes"
	}
	fmt.Fprintf(stdout, "\nPoint each Ingress host's DNS at %s. A host whose tlsRef Secret\n", where)
	fmt.Fprintln(stdout, "holds tls.crt and tls.key is served over HTTPS, and HTTP redirects there.")
	fmt.Fprintln(stdout, "Routes: kt get ingresses")
}
