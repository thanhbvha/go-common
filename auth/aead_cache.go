package auth

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"sync"
	"sync/atomic"

	"github.com/thanhbvha/go-common/v2/utils/crypt"
)

// maxGCMEncryptions is NIST SP 800-38D's limit for random 96-bit nonces under
// one key (2^32). The counter is per process, so it only bounds this instance.
const maxGCMEncryptions = 1 << 32

type cachedAEADKey struct {
	id     string
	digest [sha256.Size]byte
}

type cachedAEAD struct {
	aead  cipher.AEAD
	count atomic.Uint64
}

type aeadCache struct {
	values sync.Map
	// limit overrides maxGCMEncryptions in tests.
	limit uint64
}

func (c *aeadCache) load(keyID string, key []byte) (*cachedAEAD, error) {
	cacheKey := cachedAEADKey{id: keyID, digest: sha256.Sum256(key)}
	if cached, ok := c.values.Load(cacheKey); ok {
		return cached.(*cachedAEAD), nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	actual, _ := c.values.LoadOrStore(cacheKey, &cachedAEAD{aead: aead})
	return actual.(*cachedAEAD), nil
}

func (c *aeadCache) encrypt(keyID string, key, plaintext, aad []byte) ([]byte, error) {
	entry, err := c.load(keyID, key)
	if err != nil {
		return nil, err
	}
	limit := c.limit
	if limit == 0 {
		limit = maxGCMEncryptions
	}
	if entry.count.Add(1) > limit {
		return nil, ErrKeyUsageExceeded
	}
	nonce := make([]byte, entry.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	return entry.aead.Seal(nonce, nonce, plaintext, aad), nil
}

func (c *aeadCache) decrypt(keyID string, key, ciphertext, aad []byte) ([]byte, error) {
	entry, err := c.load(keyID, key)
	if err != nil {
		return nil, err
	}
	aead := entry.aead
	if len(ciphertext) < aead.NonceSize() {
		return nil, crypt.ErrCiphertextTooShort
	}
	nonce, encrypted := ciphertext[:aead.NonceSize()], ciphertext[aead.NonceSize():]
	return aead.Open(nil, nonce, encrypted, aad)
}
