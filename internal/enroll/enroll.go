// Package enroll issues and redeems one-time worker enrollment tokens. A token
// is presented once by a joining worker; redeeming it lets the master issue
// that worker its mTLS client certificate. Token secrets are stored hashed.
//
// Tokens are in the control-plane state, one key each. Redeeming one is a
// compare-and-swap, so it stays one-time however many masters and commands
// write at once.
package enroll

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/savana-id/kontiner/internal/store"
)

var (
	// ErrNotFound means no token has the given ID.
	ErrNotFound = errors.New("enrollment token not found")
	// ErrExpired means the token's TTL has passed.
	ErrExpired = errors.New("enrollment token expired")
	// ErrRedeemed means the token was already used.
	ErrRedeemed = errors.New("enrollment token already redeemed")
	// ErrBadSecret means the token secret did not match.
	ErrBadSecret = errors.New("enrollment token secret mismatch")
)

// Token is the stored record of an enrollment token. The secret is kept only
// as a hash; the plaintext is returned once at issue time.
type Token struct {
	ID         string    `json:"id"`
	SecretHash string    `json:"secretHash"`
	ExpiresAt  time.Time `json:"expiresAt"`
	Redeemed   bool      `json:"redeemed"`
	RedeemedBy string    `json:"redeemedBy,omitempty"`
	RedeemedAt time.Time `json:"redeemedAt,omitempty"`
	// KeyDigest identifies the key the token was redeemed for (the CSR's
	// public key), so the same worker can resume a join whose response was
	// lost; see Resume.
	KeyDigest string `json:"keyDigest,omitempty"`
}

// ErrNotResumable means a redeemed token cannot be resumed by this caller.
var ErrNotResumable = errors.New("enrollment token was redeemed for another node or key, or has expired")

const (
	prefix = "jointoken/"
	// keepExpired is how long an expired token still says that it expired.
	keepExpired = 24 * time.Hour
)

// Store is the set of enrollment tokens in a KV.
type Store struct {
	kv  store.KV
	now func() time.Time
}

// NewStore returns the tokens in kv.
func NewStore(kv store.KV) *Store { return &Store{kv: kv, now: time.Now} }

// Issue creates a token valid for ttl and returns the one-time token string in
// the form "id.secret" to hand to a worker, plus the stored record.
func (s *Store) Issue(ttl time.Duration) (string, Token, error) {
	id, err := randomHex(8)
	if err != nil {
		return "", Token{}, err
	}
	secret, err := randomHex(24) // 192-bit secret
	if err != nil {
		return "", Token{}, err
	}
	tok := Token{
		ID:         id,
		SecretHash: hashSecret(secret),
		ExpiresAt:  s.now().Add(ttl).UTC(),
	}
	if err := s.prune(); err != nil {
		return "", Token{}, err
	}
	if err := s.put(tok, 0); err != nil {
		return "", Token{}, err
	}
	return id + "." + secret, tok, nil
}

// prune removes the tokens that expired long ago.
func (s *Store) prune() error {
	all, err := s.List()
	if err != nil {
		return err
	}
	for _, t := range all {
		if s.now().Sub(t.ExpiresAt) > keepExpired {
			if err := s.kv.Delete(prefix+t.ID, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
				return err
			}
		}
	}
	return nil
}

// Redeem consumes the token identified by the "id.secret" string on behalf of
// nodeName. It fails if the token is unknown, expired, already redeemed, or the
// secret is wrong.
func (s *Store) Redeem(tokenString, nodeName string) (Token, error) {
	return s.RedeemFor(tokenString, nodeName, "")
}

// RedeemFor is Redeem that also records the digest of the key the worker
// enrolls with.
func (s *Store) RedeemFor(tokenString, nodeName, keyDigest string) (Token, error) {
	id, secret, ok := strings.Cut(tokenString, ".")
	if !ok {
		return Token{}, errors.New("enroll: token must be in the form id.secret")
	}
	t, rev, err := s.get(id)
	if err != nil {
		return Token{}, err
	}
	if t.Redeemed {
		return Token{}, ErrRedeemed
	}
	if s.now().After(t.ExpiresAt) {
		return Token{}, ErrExpired
	}
	if !t.has(secret) {
		return Token{}, ErrBadSecret
	}
	t.Redeemed, t.RedeemedBy, t.RedeemedAt, t.KeyDigest = true, nodeName, s.now().UTC(), keyDigest
	if err := s.put(t, rev); errors.Is(err, store.ErrConflict) {
		return Token{}, ErrRedeemed // the only change a token ever sees
	} else if err != nil {
		return Token{}, err
	}
	return t, nil
}

// Resume checks that an already redeemed token was redeemed by nodeName for
// the same key, with the right secret and before the token's original expiry.
// It lets a worker whose join response was lost retry with the same token and
// key; it never consumes anything.
func (s *Store) Resume(tokenString, nodeName, keyDigest string) (Token, error) {
	id, secret, ok := strings.Cut(tokenString, ".")
	if !ok || keyDigest == "" {
		return Token{}, ErrNotResumable
	}
	t, _, err := s.get(id)
	if err != nil {
		return Token{}, err
	}
	if !t.has(secret) {
		return Token{}, ErrBadSecret
	}
	if !t.Redeemed || t.RedeemedBy != nodeName || t.KeyDigest != keyDigest || s.now().After(t.ExpiresAt) {
		return Token{}, ErrNotResumable
	}
	return t, nil
}

// List returns all stored tokens, by ID.
func (s *Store) List() ([]Token, error) {
	items, err := s.kv.List(prefix)
	if err != nil {
		return nil, err
	}
	var out []Token
	for _, k := range slices.Sorted(maps.Keys(items)) {
		var t Token
		if err := json.Unmarshal(items[k].Value, &t); err != nil {
			return nil, fmt.Errorf("enroll: %s: %w", k, err)
		}
		out = append(out, t)
	}
	return out, nil
}

// Add stores tokens that were issued elsewhere, and leaves those alone that
// are there already.
func (s *Store) Add(tokens []Token) error {
	for _, t := range tokens {
		if err := s.put(t, 0); err != nil && !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	return nil
}

// Clear removes every token.
func (s *Store) Clear() error {
	items, err := s.kv.List(prefix)
	if err != nil {
		return err
	}
	for k := range items {
		if err := s.kv.Delete(k, -1); err != nil && !errors.Is(err, store.ErrNotFound) {
			return err
		}
	}
	return nil
}

func (s *Store) get(id string) (Token, int64, error) {
	it, err := s.kv.Get(prefix + id)
	if errors.Is(err, store.ErrNotFound) {
		return Token{}, 0, ErrNotFound
	}
	if err != nil {
		return Token{}, 0, err
	}
	var t Token
	if err := json.Unmarshal(it.Value, &t); err != nil {
		return Token{}, 0, fmt.Errorf("enroll: token %s: %w", id, err)
	}
	return t, it.Revision, nil
}

func (s *Store) put(t Token, rev int64) error {
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	_, err = s.kv.Put(prefix+t.ID, raw, rev)
	return err
}

func (t Token) has(secret string) bool {
	return subtle.ConstantTimeCompare([]byte(t.SecretHash), []byte(hashSecret(secret))) == 1
}

func hashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
