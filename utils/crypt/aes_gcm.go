package crypt

import (
	"crypto/aes"
	"crypto/cipher"
)

func newAESGCM(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, ErrInvalidKeySize
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// EncryptAESGCM encrypts the plaintext using AES-256 GCM.
// key must be exactly 32 bytes.
// additionalData (AAD) is optional and provides extra integrity without being encrypted.
// The returned ciphertext will have the 12-byte nonce prepended to it.
func EncryptAESGCM(key, plaintext, additionalData []byte) ([]byte, error) {
	aead, err := newAESGCM(key)
	if err != nil {
		return nil, err
	}
	return sealAEAD(aead, plaintext, additionalData), nil
}

// DecryptAESGCM decrypts the ciphertext using AES-256 GCM.
// key must be exactly 32 bytes.
// additionalData must match what was passed during encryption.
// The ciphertext is expected to have the 12-byte nonce prepended to it.
func DecryptAESGCM(key, ciphertext, additionalData []byte) ([]byte, error) {
	aead, err := newAESGCM(key)
	if err != nil {
		return nil, err
	}
	return openAEAD(aead, ciphertext, additionalData, "AES-GCM")
}
