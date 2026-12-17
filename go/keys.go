package schedr

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
)

const pemPrivateKey = "PRIVATE KEY"

// maxKeyFile is more than any PEM private key takes.
const maxKeyFile = 64 * 1024

// Key is a postman's Ed25519 private key. Its file is PKCS#8 PEM, as `schedr-postman keys new` and
// `openssl genpkey -algorithm ed25519` write it. However it is printed, it shows its public key's
// fingerprint only.
type Key struct {
	// In a function, which fmt shows as an address where it can't call Format: a Key inside another
	// struct's unexported field. (It follows a pointer for a verb it doesn't expect.)
	private func() ed25519.PrivateKey
}

func keyOf(private ed25519.PrivateKey) *Key {
	return &Key{private: func() ed25519.PrivateKey { return private }}
}

// GenerateKey makes a new key.
func GenerateKey() (*Key, error) {
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("schedr: making a key: %w", err)
	}
	return keyOf(private), nil
}

// ParseKey reads a key from PKCS#8 PEM.
func ParseKey(text []byte) (*Key, error) {
	for {
		var block *pem.Block
		block, text = pem.Decode(text)
		if block == nil {
			return nil, errors.New("schedr: no `PRIVATE KEY` in PEM: make a key with " +
				"`schedr-postman keys new` or `openssl genpkey -algorithm ed25519`")
		}
		if block.Type != pemPrivateKey {
			continue
		}
		parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("schedr: the private key doesn't read: %w", err)
		}
		private, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("schedr: the private key is a %T, not an Ed25519 one", parsed)
		}
		return keyOf(private), nil
	}
}

// ReadKey reads the key at path, a regular file only its owner may read: one others can read is
// refused, as schedr-postman refuses it.
func ReadKey(path string) (*Key, error) {
	// Not waiting on a FIFO; the open file checked, so what is read is what was checked.
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("schedr: the key file: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("schedr: the key file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("schedr: %s isn't a regular file", path)
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return nil, fmt.Errorf("schedr: %s can be read by others (mode %o): a private key is its "+
			"owner's alone; `chmod 600` it", path, mode)
	}
	text, err := io.ReadAll(io.LimitReader(file, maxKeyFile))
	if err != nil {
		return nil, fmt.Errorf("schedr: the key file: %w", err)
	}
	key, err := ParseKey(text)
	if err != nil {
		return nil, fmt.Errorf("%w (%s)", err, path)
	}
	return key, nil
}

// PEM is the key as its file holds it. It is the secret itself.
func (k *Key) PEM() ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(k.private())
	if err != nil {
		return nil, fmt.Errorf("schedr: writing the key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: pemPrivateKey, Bytes: der}), nil
}

// WriteFile writes the key to path, a new file only its owner may read.
func (k *Key) WriteFile(path string) error {
	text, err := k.PEM()
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("schedr: the key file: %w", err)
	}
	_, err = file.Write(text)
	err = errors.Join(err, file.Sync(), file.Close())
	if err != nil {
		return fmt.Errorf("schedr: the key file: %w", err)
	}
	return nil
}

// Public is its public key, what peers list to trust it.
func (k *Key) Public() PublicKey {
	var public PublicKey
	copy(public[:], k.private().Public().(ed25519.PublicKey))
	return public
}

// String shows the public key's fingerprint, never the secret.
func (k Key) String() string {
	if k.private == nil {
		return "schedr.Key(none)"
	}
	return "schedr.Key(" + k.Public().ID() + ")"
}

// Format is String, whatever the verb.
func (k Key) Format(state fmt.State, _ rune) { io.WriteString(state, k.String()) }

func (k *Key) sign(message []byte) []byte { return ed25519.Sign(k.private(), message) }

// PublicKey is an Ed25519 public key. As text it is base64, as `schedr-postman keys new` prints it
// and `[[postman.peers]]` lists it.
type PublicKey [ed25519.PublicKeySize]byte

// ParsePublicKey reads a public key from its base64.
func ParsePublicKey(text string) (PublicKey, error) {
	var public PublicKey
	raw, err := decode64(text)
	if err != nil || len(raw) != len(public) {
		return public, fmt.Errorf("schedr: %q isn't an Ed25519 public key (32 bytes, base64)", text)
	}
	copy(public[:], raw)
	return public, nil
}

// String is the key's base64.
func (p PublicKey) String() string { return base64.StdEncoding.EncodeToString(p[:]) }

// ID is the key's fingerprint, what [HeaderKeyID] names it by: the SHA-256 of its 32 bytes, hex.
func (p PublicKey) ID() string {
	digest := sha256.Sum256(p[:])
	return hex.EncodeToString(digest[:])
}

// MarshalText writes the key's base64.
func (p PublicKey) MarshalText() ([]byte, error) { return []byte(p.String()), nil }

// UnmarshalText reads the key's base64.
func (p *PublicKey) UnmarshalText(text []byte) error {
	public, err := ParsePublicKey(string(text))
	if err != nil {
		return err
	}
	*p = public
	return nil
}

func (p PublicKey) verifies(message, signature []byte) bool {
	return ed25519.Verify(p[:], message, signature)
}
