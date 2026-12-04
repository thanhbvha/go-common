package auth

import (
	"strings"
	"testing"
	"time"
)

func TestEncryptedManager(t *testing.T) {
	jwtSecret := "my-jwt-secret-key-must-be-32bytes"
	// AES-256 key must be exactly 32 bytes
	aesKey := "12345678901234567890123456789012"

	manager, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{AllowUnboundTokens: true, SecretKey: jwtSecret, AESKey: aesKey})
	if err != nil {
		t.Fatalf("Failed to create EncryptedManager: %v", err)
	}

	user := UserInfo{
		ID:    "u_999",
		Role:  "superuser",
		Email: "super@example.com",
	}

	// 1. Generate Token with nil AAD
	token, err := manager.GenerateToken(user, 1*time.Hour, nil)
	if err != nil {
		t.Fatalf("Failed to generate encrypted token: %v", err)
	}

	// Check that the token does NOT contain the raw UserInfo in plaintext.
	// We'll just do a very basic check that 'superuser' string is not in the base64 part.
	if strings.Contains(token, "superuser") {
		t.Error("Token appears to contain unencrypted payload string")
	}

	// 2. Validate Token with nil AAD
	extractedUser, err := manager.ValidateToken(token, nil)
	if err != nil {
		t.Fatalf("Failed to validate encrypted token: %v", err)
	}

	if extractedUser.ID != user.ID {
		t.Errorf("Expected ID %s, got %s", user.ID, extractedUser.ID)
	}
	if extractedUser.Role != user.Role {
		t.Errorf("Expected Role %s, got %s", user.Role, extractedUser.Role)
	}

	// 3. Test Invalid AES Key Size Initialization
	_, err = NewEncryptedManagerWithOptions(EncryptedManagerOptions{AllowUnboundTokens: true, SecretKey: jwtSecret, AESKey: "short-key"})
	if err == nil {
		t.Error("Expected error when initializing with invalid AES key size")
	}

	// 4. Test short JWT secret rejection
	_, err = NewEncryptedManagerWithOptions(EncryptedManagerOptions{AllowUnboundTokens: true, SecretKey: "tooshort", AESKey: aesKey})
	if err == nil {
		t.Error("Expected error when initializing with short jwtSecret")
	}
}

func TestEncryptedManager_WithAAD(t *testing.T) {
	jwtSecret := "my-jwt-secret-key-must-be-32bytes"
	aesKey := "12345678901234567890123456789012"
	aad := []byte("tenant-id-123")

	manager, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{AllowUnboundTokens: true, SecretKey: jwtSecret, AESKey: aesKey})
	if err != nil {
		t.Fatalf("Failed to create EncryptedManager: %v", err)
	}

	user := UserInfo{
		ID: "u_aad",
	}

	token, err := manager.GenerateToken(user, 1*time.Hour, aad)
	if err != nil {
		t.Fatalf("Failed to generate token with AAD: %v", err)
	}

	extractedUser, err := manager.ValidateToken(token, aad)
	if err != nil {
		t.Fatalf("Failed to validate token with AAD: %v", err)
	}

	if extractedUser.ID != user.ID {
		t.Errorf("Expected ID %s, got %s", user.ID, extractedUser.ID)
	}

	// Try to validate with no AAD
	_, err = manager.ValidateToken(token, nil)
	if err == nil {
		t.Error("Expected error when validating AAD-encrypted token with no AAD")
	}

	_, err = manager.ValidateToken(token, []byte("wrong-tenant"))
	if err == nil {
		t.Error("Expected error when validating AAD-encrypted token with wrong AAD")
	}
}
