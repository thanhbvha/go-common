package crypt

import (
	"crypto/cipher"

	"golang.org/x/crypto/chacha20poly1305"
)

func newChaCha20(key []byte) (cipher.AEAD, error) {
	if len(key) != chacha20poly1305.KeySize {
		return nil, ErrInvalidKeySize
	}
	return chacha20poly1305.New(key)
}

// EncryptChaCha20 encrypts the plaintext using ChaCha20-Poly1305.
// key must be exactly 32 bytes.
// additionalData (AAD) is optional and provides extra integrity.
// The returned ciphertext will have a 12-byte nonce prepended.
func EncryptChaCha20(key, plaintext, additionalData []byte) ([]byte, error) {
	aead, err := newChaCha20(key)
	if err != nil {
		return nil, err
	}
	return sealAEAD(aead, plaintext, additionalData), nil
}

// DecryptChaCha20 decrypts the ciphertext using ChaCha20-Poly1305.
// key must be exactly 32 bytes.
// additionalData must match what was passed during encryption.
// The ciphertext is expected to have the 12-byte nonce prepended to it.
func DecryptChaCha20(key, ciphertext, additionalData []byte) ([]byte, error) {
	aead, err := newChaCha20(key)
	if err != nil {
		return nil, err
	}
	return openAEAD(aead, ciphertext, additionalData, "ChaCha20-Poly1305")
}
