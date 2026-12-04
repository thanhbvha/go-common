// Package crypt provides modern, secure cryptographic utilities.
//
// It implements best-practice algorithms for symmetric encryption (AES-256 GCM, ChaCha20-Poly1305),
// cryptographic hashing (SHA-3, BLAKE2b), and secure password hashing (Argon2id).
package crypt

import (
	"crypto/rand"
	"encoding/hex"
)

// GenerateRandomBytes generates cryptographically secure random bytes of given length.
func GenerateRandomBytes(length int) ([]byte, error) {
	if length < 0 {
		return nil, ErrInvalidLength
	}
	b := make([]byte, length)
	_, _ = rand.Read(b) // since Go 1.24 it never returns an error; failure crashes the process
	return b, nil
}

// GenerateKey32 generates a 32-byte (256-bit) cryptographically secure random key.
func GenerateKey32() ([]byte, error) {
	return GenerateRandomBytes(32)
}

// GenerateRandomString generates a cryptographically secure random hex string of given byte length.
// Note: The resulting string will be twice as long as byteLength.
func GenerateRandomString(byteLength int) (string, error) {
	b, err := GenerateRandomBytes(byteLength)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
