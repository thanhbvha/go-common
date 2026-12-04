package auth

import (
	"errors"
	"testing"
	"time"
)

func TestEncryptedManagerAsymmetricSigning(t *testing.T) {
	for _, alg := range []string{AlgRS256, AlgES256, AlgEdDSA} {
		t.Run(alg, func(t *testing.T) {
			private, public := pemPair(t, alg)
			build := func(key []byte) *EncryptedManager {
				provider, err := NewStaticKeyProvider("k1", map[string][]byte{"k1": key})
				if err != nil {
					t.Fatal(err)
				}
				m, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{SigningKeys: provider, AESKey: testAES, Issuer: "i", Audience: []string{"a"}})
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			issuer, reader := build(private), build(public)
			token, err := issuer.GenerateToken(UserInfo{ID: "u", Role: "admin"}, time.Minute, []byte("aad"))
			if err != nil {
				t.Fatal(err)
			}
			user, err := reader.ValidateToken(token, []byte("aad"))
			if err != nil || user.Role != "admin" {
				t.Fatalf("reader: %v %v", user, err)
			}
			if _, err := reader.GenerateToken(UserInfo{ID: "u"}, time.Minute, nil); !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("verify-only encrypted manager signed a token: %v", err)
			}
			if _, err := reader.ValidateToken(token, []byte("other")); err == nil {
				t.Fatal("AAD binding lost")
			}
			_, otherPublic := pemPair(t, alg)
			if _, err := build(otherPublic).ValidateToken(token, []byte("aad")); err == nil {
				t.Fatal("token verified under a different public key")
			}
		})
	}
}

func TestRoleAllowed(t *testing.T) {
	for _, tc := range []struct {
		role    string
		allowed []string
		want    bool
	}{
		{"admin", []string{"admin"}, true},
		{"admin", []string{"user", "admin"}, true},
		{"Admin", []string{"admin"}, false}, // exact match
		{"", []string{""}, false},           // no role never passes
		{"", []string{"admin"}, false},
		{"admin", nil, false},
		{"admin", []string{""}, false},
	} {
		if got := RoleAllowed(tc.role, tc.allowed...); got != tc.want {
			t.Errorf("RoleAllowed(%q,%q)=%v want %v", tc.role, tc.allowed, got, tc.want)
		}
	}
	if UserHasRole(nil, "admin") || !UserHasRole(&UserInfo{Role: "admin"}, "admin") {
		t.Fatal("UserHasRole")
	}
}
