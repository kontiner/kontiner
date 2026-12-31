package cluster

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
)

// ErrLabel means that a label is not one, or that a node would have too many.
var ErrLabel = errors.New("invalid label")

// MaxLabels is how many a node can have.
const MaxLabels = 32

var labelText = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._/-]{0,61}[A-Za-z0-9])?$`)

// ValidateLabel checks a label of a node. A value can be empty.
func ValidateLabel(key, value string) error {
	if !labelText.MatchString(key) {
		return fmt.Errorf("%w: key %q: want 1 to 63 letters, digits, and . _ / - inside", ErrLabel, key)
	}
	if value != "" && !labelText.MatchString(value) {
		return fmt.Errorf("%w: value %q of %s: want at most 63 letters, digits, and . _ / - inside", ErrLabel, value, key)
	}
	return nil
}

// Matches reports whether the node has all labels of selector; if not, which
// one is missing.
func (n Node) Matches(selector map[string]string) (bool, string) {
	for _, k := range slices.Sorted(maps.Keys(selector)) {
		v, has := n.Labels[k]
		if !has {
			return false, fmt.Sprintf("node has no label %s=%s", k, selector[k])
		}
		if v != selector[k] {
			return false, fmt.Sprintf("node has label %s=%s, not %s", k, v, selector[k])
		}
	}
	return true, ""
}

// SetLabels sets and removes labels of a node, and leaves its others.
func (r *NodeRegistry) SetLabels(name string, set map[string]string, remove []string) (Node, error) {
	for k, v := range set {
		if err := ValidateLabel(k, v); err != nil {
			return Node{}, err
		}
		if slices.Contains(remove, k) {
			return Node{}, fmt.Errorf("%w: %s is both set and removed", ErrLabel, k)
		}
	}
	return r.update(name, func(n *Node) error {
		labels := maps.Clone(n.Labels)
		if labels == nil {
			labels = map[string]string{}
		}
		maps.Copy(labels, set)
		for _, k := range remove {
			delete(labels, k)
		}
		if len(labels) > MaxLabels {
			return fmt.Errorf("%w: a node can have at most %d", ErrLabel, MaxLabels)
		}
		n.Labels = labels
		return nil
	})
}
