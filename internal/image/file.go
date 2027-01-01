package image

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// maxScan caps the unpacked size of a layer that ReadFile looks through.
const maxScan = 1 << 30

// Tags returns the tags of a repository, such as ghcr.io/team/app.
func (r Registry) Tags(ctx context.Context, repository string) ([]string, error) {
	repo, err := name.NewRepository(repository, name.StrictValidation)
	if err != nil {
		return nil, err
	}
	return remote.List(repo, r.options(ctx)...)
}

// TagDigest returns the digest that a tag has now. Unlike Resolve, it is the one
// of the whole image, for all its platforms.
func (r Registry) TagDigest(ctx context.Context, ref Reference) (Digest, error) {
	nref, err := nameRef(ref, Digest{})
	if err != nil {
		return Digest{}, err
	}
	desc, err := remote.Get(nref, r.options(ctx)...)
	if err != nil {
		return Digest{}, err
	}
	return ParseDigest(desc.Digest.String())
}

// ReadFile returns a regular file of an image, of at most limit bytes, without
// unpacking the image. ref should have a digest, so that the file is the one
// that the digest stands for.
func (r Registry) ReadFile(ctx context.Context, ref Reference, plat Platform, file string, limit int64) ([]byte, error) {
	nref, err := nameRef(ref, ref.Digest)
	if err != nil {
		return nil, err
	}
	img, err := r.image(ctx, nref, plat)
	if err != nil {
		return nil, err
	}
	layers, err := img.Layers()
	if err != nil {
		return nil, err
	}
	for _, l := range slices.Backward(layers) { // the last layer with it wins
		b, err := layerFile(l, file, limit)
		if err != nil || b != nil {
			return b, err
		}
	}
	return nil, fmt.Errorf("image %s has no file %s", ref, file)
}

// layerFile returns a file of a layer, or nil. It reads the layer to its end,
// where the digest is checked.
func layerFile(l v1.Layer, file string, limit int64) ([]byte, error) {
	rc, err := l.Uncompressed()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	in := &io.LimitedReader{R: rc, N: maxScan}
	tr := tar.NewReader(in)
	var found []byte
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if path.Clean("/"+h.Name) != path.Clean("/"+file) {
			continue
		}
		if h.Typeflag != tar.TypeReg || h.Size > limit {
			return nil, fmt.Errorf("%s in the image is no file of at most %d bytes", file, limit)
		}
		if found, err = io.ReadAll(tr); err != nil {
			return nil, err
		}
	}
	if _, err := io.Copy(io.Discard, in); err != nil {
		return nil, err
	}
	if in.N == 0 {
		return nil, errors.New("the layer is too large")
	}
	return found, nil
}
