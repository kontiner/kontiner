package image

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

// Resolver resolves a reference (possibly a tag) to a concrete digest for a
// platform. A production resolver queries the registry; it is an interface so
// the puller is testable without a registry.
type Resolver interface {
	Resolve(ctx context.Context, ref Reference, plat Platform) (Digest, error)
}

// Fetcher downloads the image for a digest and extracts its rootfs into
// rootfsDir, handling OCI layers and whiteouts and verifying the digest and
// platform. It returns the image's run config.
type Fetcher interface {
	Fetch(ctx context.Context, ref Reference, dig Digest, plat Platform, rootfsDir string) (Config, error)
}

// Puller resolves and fetches images into a content-addressed cache.
type Puller struct {
	Resolver Resolver
	Fetcher  Fetcher
	Cache    Cache
}

// Ensure makes sure the image's rootfs is cached and returns its digest. It
// checks a tenant's access to the registry before reusing a cached image
// (mayReuse). The image is extracted into a private staging directory and moved
// into the cache only when complete, so a failed or concurrent pull never
// touches another pull's entry.
func (p Puller) Ensure(ctx context.Context, ref Reference, plat Platform) (Digest, error) {
	dig := ref.Digest
	if dig.IsZero() {
		resolved, err := p.Resolver.Resolve(ctx, ref, plat)
		if err != nil {
			return Digest{}, fmt.Errorf("resolve %s: %w", ref, err)
		}
		dig = resolved
	}

	if p.Cache.Has(dig) {
		// Resolving a tag has already checked access to the repository.
		if ref.Digest.IsZero() {
			p.Cache.allow(dig, tenantBox(ctx), ref)
		} else if err := p.mayReuse(ctx, ref, plat); err != nil {
			return Digest{}, fmt.Errorf("authorize cached %s: %w", ref, err)
		}
		return dig, nil
	}

	st, err := p.Cache.Stage()
	if err != nil {
		return Digest{}, err
	}
	cfg, err := p.Fetcher.Fetch(ctx, ref, dig, plat, st.RootfsDir())
	if err != nil {
		st.Discard()
		return Digest{}, fmt.Errorf("fetch %s: %w", dig, err)
	}
	if err := errors.Join(st.SaveConfig(cfg), st.MarkPulled()); err != nil {
		st.Discard()
		return Digest{}, err
	}
	if err := st.Commit(dig); err != nil {
		return Digest{}, err
	}
	p.Cache.allow(dig, tenantBox(ctx), ref)
	return dig, nil
}

// reuseWait is how long a cached image that the Box may use already waits
// for a registry that does not answer.
const reuseWait = 10 * time.Second

// mayReuse reports whether the caller may start the cached image that ref
// pins. Boxes without a tenant share the node's trust, so the cache is enough.
// A tenant's Box must prove to the registry that it may read the image, since
// another tenant may have pulled it. While the registry is down, an earlier
// proof on this worker counts, so applications still start. A refusal ends it.
func (p Puller) mayReuse(ctx context.Context, ref Reference, plat Platform) error {
	box := tenantBox(ctx)
	if box == "" {
		return nil
	}
	if p.Resolver == nil {
		return errors.New("no registry resolver for cached image")
	}
	ask, allowed := ctx, p.Cache.allowed(ref.Digest, box, ref)
	if allowed {
		var cancel context.CancelFunc
		ask, cancel = context.WithTimeout(ctx, reuseWait)
		defer cancel()
	}
	_, err := p.Resolver.Resolve(ask, ref, plat)
	switch {
	case err == nil:
		p.Cache.allow(ref.Digest, box, ref)
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case !registryDown(err):
		return errors.Join(err, p.Cache.disallow(ref.Digest, box, ref))
	case allowed:
		return nil
	}
	return err
}

// registryDown reports whether err says that the registry gave no answer, or
// that it failed, rather than that it refused.
func registryDown(err error) bool {
	var status *transport.Error
	if errors.As(err, &status) {
		return status.StatusCode >= 500 || status.StatusCode == http.StatusTooManyRequests
	}
	var network net.Error // also a deadline, and all errors of the HTTP client
	return errors.As(err, &network)
}
