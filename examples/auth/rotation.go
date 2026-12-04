package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/thanhbvha/go-common/v2/auth"
)

// runRotationDemo walks through every key-management feature without a server:
//
//  1. static keyrings: v1 tokens stay valid after the active key moves to v2
//  2. ReloadableKeyProvider: the active key changes at runtime, no restart
//  3. asymmetric keys: a reader holding only the public key verifies and decrypts
//     but cannot sign
func runRotationDemo() error {
	signingV1, err := requiredEnv("AUTH_SIGNING_KEY_V1")
	if err != nil {
		return err
	}
	signingV2, err := requiredEnv("AUTH_SIGNING_KEY_V2")
	if err != nil {
		return err
	}
	encryptionV1, err := requiredEnv("AUTH_ENCRYPTION_KEY_V1")
	if err != nil {
		return err
	}
	encryptionV2, err := requiredEnv("AUTH_ENCRYPTION_KEY_V2")
	if err != nil {
		return err
	}
	if err := demoStaticRotation(signingV1, signingV2, encryptionV1, encryptionV2); err != nil {
		return err
	}
	if err := demoReloadableKeys(signingV1, signingV2); err != nil {
		return err
	}
	return demoAsymmetricEncrypted(encryptionV1)
}

func demoStaticRotation(signingV1, signingV2, encryptionV1, encryptionV2 string) error {
	signingKeys := map[string][]byte{
		"signing-v1": []byte(signingV1),
		"signing-v2": []byte(signingV2),
	}
	encryptionKeys := map[string][]byte{
		"encryption-v1": []byte(encryptionV1),
		"encryption-v2": []byte(encryptionV2),
	}
	// Both keyrings hold both keys; only the active ID differs. During a rollout,
	// first deploy the keyring with v2 present but v1 active everywhere, then
	// switch the active ID, so every instance can verify v2 before any issues it.
	oldSigning, err := auth.NewStaticKeyProvider("signing-v1", signingKeys)
	if err != nil {
		return fmt.Errorf("configure old signing keyring: %w", err)
	}
	newSigning, err := auth.NewStaticKeyProvider("signing-v2", signingKeys)
	if err != nil {
		return fmt.Errorf("configure rotated signing keyring: %w", err)
	}
	oldEncryption, err := auth.NewStaticKeyProvider("encryption-v1", encryptionKeys)
	if err != nil {
		return fmt.Errorf("configure old encryption keyring: %w", err)
	}
	newEncryption, err := auth.NewStaticKeyProvider("encryption-v2", encryptionKeys)
	if err != nil {
		return fmt.Errorf("configure rotated encryption keyring: %w", err)
	}

	policy := func(signing auth.KeyProvider) auth.ManagerOptions {
		return auth.ManagerOptions{SigningKeys: signing, Issuer: exampleIssuer, Audience: []string{exampleAudience}, MaxLifetime: time.Hour}
	}
	oldManager, err := auth.NewManagerWithOptions(policy(oldSigning))
	if err != nil {
		return err
	}
	rotatedManager, err := auth.NewManagerWithOptions(policy(newSigning))
	if err != nil {
		return err
	}
	oldToken, err := oldManager.GenerateToken(auth.UserInfo{ID: "rotation-user", Role: "admin"}, time.Hour)
	if err != nil {
		return err
	}
	claims, err := rotatedManager.ValidateToken(oldToken)
	if err != nil {
		return fmt.Errorf("rotated signing keyring rejected v1 token: %w", err)
	}

	aad, err := (auth.AADContext{
		Issuer: exampleIssuer, Audience: exampleAudience, SessionID: "rotation-session",
	}).Bytes()
	if err != nil {
		return err
	}
	encrypted := func(signing, encryption auth.KeyProvider) (*auth.EncryptedManager, error) {
		return auth.NewEncryptedManagerWithOptions(auth.EncryptedManagerOptions{
			SigningKeys: signing, EncryptionKeys: encryption,
			Issuer: exampleIssuer, Audience: []string{exampleAudience},
			MaxLifetime: time.Hour, AADPolicy: auth.RequireAAD,
		})
	}
	oldEncrypted, err := encrypted(oldSigning, oldEncryption)
	if err != nil {
		return err
	}
	rotatedEncrypted, err := encrypted(newSigning, newEncryption)
	if err != nil {
		return err
	}
	encryptedToken, err := oldEncrypted.GenerateToken(auth.UserInfo{ID: "rotation-user", Role: "admin"}, time.Hour, aad)
	if err != nil {
		return err
	}
	details, err := rotatedEncrypted.ValidateTokenDetails(encryptedToken, aad)
	if err != nil {
		return fmt.Errorf("rotated encryption keyring rejected v1 token: %w", err)
	}

	fmt.Printf("standard rotation OK: subject=%s signing key v1 remains verifiable\n", claims.Subject)
	fmt.Printf("encrypted rotation OK: subject=%s ekid=%s format=v%d\n",
		details.RegisteredClaims.Subject, details.EncryptionKeyID, details.FormatVersion)
	return nil
}

// secretStore stands in for Vault, a KMS or a mounted secret file. Its active
// key can change while the process runs.
type secretStore struct {
	mu     sync.Mutex
	active string
	keys   map[string][]byte
}

func (s *secretStore) load(context.Context) (string, map[string][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make(map[string][]byte, len(s.keys))
	for id, key := range s.keys {
		copied[id] = key
	}
	return s.active, copied, nil
}

func (s *secretStore) activate(id string) {
	s.mu.Lock()
	s.active = id
	s.mu.Unlock()
}

// demoReloadableKeys rotates the active signing key while the manager keeps
// running. The provider caches the keyring and reloads it every TTL, so the hot
// path never waits on the secret store; if a reload fails it keeps serving the
// last good keyring.
func demoReloadableKeys(signingV1, signingV2 string) error {
	store := &secretStore{active: "signing-v1", keys: map[string][]byte{
		"signing-v1": []byte(signingV1), "signing-v2": []byte(signingV2),
	}}
	const reloadEvery = 50 * time.Millisecond // minutes in production
	provider, err := auth.NewReloadableKeyProvider(context.Background(), store.load, reloadEvery)
	if err != nil {
		return err
	}
	manager, err := auth.NewManagerWithOptions(auth.ManagerOptions{
		SigningKeys: provider, Issuer: exampleIssuer, Audience: []string{exampleAudience}, MaxLifetime: time.Hour,
	})
	if err != nil {
		return err
	}
	before, err := manager.GenerateToken(auth.UserInfo{ID: "reload-user"}, time.Hour)
	if err != nil {
		return err
	}
	store.activate("signing-v2")
	time.Sleep(2 * reloadEvery)
	after, err := manager.GenerateToken(auth.UserInfo{ID: "reload-user"}, time.Hour)
	if err != nil {
		return err
	}
	for name, token := range map[string]string{"before rotation": before, "after rotation": after} {
		if _, err := manager.ValidateToken(token); err != nil {
			return fmt.Errorf("token issued %s rejected: %w", name, err)
		}
	}
	fmt.Println("reloadable keys OK: active key moved to v2 without a restart; v1 tokens still verify")
	return nil
}

// demoAsymmetricEncrypted splits an encrypted-token deployment in two: the
// issuer signs with an Ed25519 private key, a reader gets only the public key
// and the AES key. The reader can decrypt and verify, and cannot sign.
func demoAsymmetricEncrypted(aesKey string) error {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	privateDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return err
	}
	publicDER, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return err
	}
	build := func(keyPEM []byte) (*auth.EncryptedManager, error) {
		signing, err := auth.NewStaticKeyProvider("ed-1", map[string][]byte{"ed-1": keyPEM})
		if err != nil {
			return nil, err
		}
		return auth.NewEncryptedManagerWithOptions(auth.EncryptedManagerOptions{
			SigningKeys: signing, AESKey: aesKey,
			Issuer: exampleIssuer, Audience: []string{exampleAudience}, MaxLifetime: time.Hour,
		})
	}
	issuer, err := build(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateDER}))
	if err != nil {
		return err
	}
	reader, err := build(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: publicDER}))
	if err != nil {
		return err
	}
	token, err := issuer.GenerateToken(auth.UserInfo{ID: "ed-user", Role: "admin"}, time.Hour, nil)
	if err != nil {
		return err
	}
	user, err := reader.ValidateToken(token, nil)
	if err != nil {
		return fmt.Errorf("reader could not verify: %w", err)
	}
	if _, err := reader.GenerateToken(auth.UserInfo{ID: "forged"}, time.Hour, nil); !errors.Is(err, auth.ErrInvalidKey) {
		return fmt.Errorf("a verify-only manager must not sign, got: %v", err)
	}
	fmt.Printf("asymmetric encrypted OK: reader decrypted subject=%s role=%s and cannot sign\n", user.ID, user.Role)
	return nil
}
