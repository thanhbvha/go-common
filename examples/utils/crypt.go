package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/thanhbvha/go-common/v2/utils/crypt"
)

type aeadCipher struct {
	name    string
	encrypt func(key, plaintext, aad []byte) ([]byte, error)
	decrypt func(key, ciphertext, aad []byte) ([]byte, error)
}

var aeadCiphers = []aeadCipher{
	{"AES-256-GCM", crypt.EncryptAESGCM, crypt.DecryptAESGCM},
	{"ChaCha20-Poly1305", crypt.EncryptChaCha20, crypt.DecryptChaCha20},
}

func runCryptExample(w io.Writer) error {
	fmt.Fprintln(w, "\n--- Cryptography ---")
	key, err := crypt.GenerateKey32()
	if err != nil {
		return fmt.Errorf("generate encryption key: %w", err)
	}
	for _, c := range aeadCiphers {
		if err := runAEADExample(w, c, key); err != nil {
			return err
		}
	}
	if err := runPasswordExample(w); err != nil {
		return err
	}
	return runHashExample(w)
}

// runAEADExample shows a round trip and the three failures callers must handle.
// Keys and ciphertexts are never printed.
func runAEADExample(w io.Writer, c aeadCipher, key []byte) error {
	plaintext := []byte("sensitive message")
	aad := []byte("tenant:example") // bound to the ciphertext but not encrypted

	ciphertext, err := c.encrypt(key, plaintext, aad)
	if err != nil {
		return fmt.Errorf("encrypt %s: %w", c.name, err)
	}
	decrypted, err := c.decrypt(key, ciphertext, aad)
	if err != nil || !bytes.Equal(decrypted, plaintext) {
		return fmt.Errorf("decrypt %s: plaintext mismatch or error: %v", c.name, err)
	}
	fmt.Fprintf(w, "%s: round trip ok, %d bytes (12-byte nonce + data + 16-byte tag)\n", c.name, len(ciphertext))

	// The same plaintext never encrypts to the same bytes: each call draws a new random nonce.
	again, err := c.encrypt(key, plaintext, aad)
	if err != nil {
		return fmt.Errorf("encrypt %s again: %w", c.name, err)
	}
	fmt.Fprintf(w, "%s: ciphertexts differ between calls: %v\n", c.name, !bytes.Equal(ciphertext, again))

	// Wrong AAD, a modified byte and a truncated input all fail authentication or length checks.
	if _, err := c.decrypt(key, ciphertext, []byte("tenant:other")); !errors.Is(err, crypt.ErrAuthenticationFailed) {
		return fmt.Errorf("%s: wrong AAD must fail authentication, got %v", c.name, err)
	}
	tampered := bytes.Clone(ciphertext)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := c.decrypt(key, tampered, aad); !errors.Is(err, crypt.ErrAuthenticationFailed) {
		return fmt.Errorf("%s: tampered data must fail authentication, got %v", c.name, err)
	}
	if _, err := c.decrypt(key, ciphertext[:4], aad); !errors.Is(err, crypt.ErrCiphertextTooShort) {
		return fmt.Errorf("%s: short input must be rejected, got %v", c.name, err)
	}
	if _, err := c.encrypt(key[:16], plaintext, aad); !errors.Is(err, crypt.ErrInvalidKeySize) {
		return fmt.Errorf("%s: 16-byte key must be rejected, got %v", c.name, err)
	}
	fmt.Fprintf(w, "%s: wrong AAD, tampering, short input and bad key size rejected\n", c.name)
	return nil
}

func runPasswordExample(w io.Writer) error {
	const password = "correct horse battery staple"
	encoded, err := crypt.HashPassword(password)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	match, err := crypt.VerifyPassword(password, encoded)
	if err != nil {
		return fmt.Errorf("verify password: %w", err)
	}
	wrong, err := crypt.VerifyPassword("wrong password", encoded)
	if err != nil {
		return fmt.Errorf("verify wrong password: %w", err)
	}
	fmt.Fprintf(w, "Password: matches=%v, wrong password matches=%v\n", match, wrong)

	// Login flow: after a successful verify, rehash when the stored cost is below the current one.
	upgrade, err := crypt.PasswordHashNeedsUpgrade(encoded)
	if err != nil {
		return fmt.Errorf("check current hash: %w", err)
	}
	// A structurally valid hash with a weaker cost (m=4096,t=1) than the current parameters.
	weaker := "$argon2id$v=19$m=4096,t=1,p=1$" + strings.Repeat("A", 22) + "$" + strings.Repeat("A", 43)
	weakerUpgrade, err := crypt.PasswordHashNeedsUpgrade(weaker)
	if err != nil {
		return fmt.Errorf("check weaker-cost hash: %w", err)
	}
	fmt.Fprintf(w, "Password: current hash needs upgrade=%v, weaker-cost hash needs upgrade=%v\n", upgrade, weakerUpgrade)

	// Malformed or oversized parameters are rejected before any memory is allocated.
	huge := "$argon2id$v=19$m=4294967295,t=1,p=1$" + strings.Repeat("A", 22) + "$" + strings.Repeat("A", 43)
	for _, bad := range []string{"", "not-a-hash", huge} {
		if _, err := crypt.VerifyPassword(password, bad); !errors.Is(err, crypt.ErrInvalidPasswordHash) {
			return fmt.Errorf("invalid hash %q must be rejected, got %v", bad, err)
		}
	}
	fmt.Fprintln(w, "Password: malformed and oversized hashes rejected")
	return nil
}

func runHashExample(w io.Writer) error {
	data := []byte("hello world")
	fmt.Fprintf(w, "SHA-256:     %s\n", crypt.HashSHA256(data))
	fmt.Fprintf(w, "SHA-512:     %s...\n", crypt.HashSHA512(data)[:32])
	fmt.Fprintf(w, "SHA3-256:    %s\n", crypt.HashSHA3_256(data))
	fmt.Fprintf(w, "BLAKE2b-256: %s\n", crypt.HashBLAKE2b(data))
	fmt.Fprintln(w, "Hashes are for checksums and IDs, never for passwords: use HashPassword.")

	token, err := crypt.GenerateRandomString(16)
	if err != nil {
		return fmt.Errorf("generate token: %w", err)
	}
	raw, err := crypt.GenerateRandomBytes(8)
	if err != nil {
		return fmt.Errorf("generate random bytes: %w", err)
	}
	if _, err := crypt.GenerateRandomBytes(-1); !errors.Is(err, crypt.ErrInvalidLength) {
		return fmt.Errorf("negative length must be rejected, got %v", err)
	}
	fmt.Fprintf(w, "Random: %d-char hex token from 16 bytes, %d raw bytes\n", len(token), len(raw))
	return nil
}
