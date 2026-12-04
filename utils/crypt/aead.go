package crypt

import (
	"crypto/cipher"
	"crypto/rand"
	"fmt"
)

// sealAEAD encrypts plaintext with a fresh random nonce and prepends the nonce
// to the returned ciphertext.
func sealAEAD(aead cipher.AEAD, plaintext, additionalData []byte) []byte {
	nonce := make([]byte, aead.NonceSize(), aead.NonceSize()+len(plaintext)+aead.Overhead())
	// Never use more than 2^32 random nonces with a given key because of the risk of a repeat.
	_, _ = rand.Read(nonce) // since Go 1.24 it never returns an error; failure crashes the process
	return aead.Seal(nonce, nonce, plaintext, additionalData)
}

// openAEAD splits the prepended nonce from ciphertext and authenticates and
// decrypts it. algorithm only labels the authentication error.
func openAEAD(aead cipher.AEAD, ciphertext, additionalData []byte, algorithm string) ([]byte, error) {
	nonceSize := aead.NonceSize()
	if len(ciphertext) < nonceSize {
		return nil, ErrCiphertextTooShort
	}
	plaintext, err := aead.Open(nil, ciphertext[:nonceSize], ciphertext[nonceSize:], additionalData)
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrAuthenticationFailed, algorithm)
	}
	return plaintext, nil
}
