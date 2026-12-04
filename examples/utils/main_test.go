package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// The canceled context makes the final signal wait return at once.
func TestRunPrintsEverySection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	var out bytes.Buffer
	if err := run(ctx, &out); err != nil {
		t.Fatalf("run() error = %v", err)
	}
	for _, want := range []string{
		"--- Cryptography ---", "AES-256-GCM: round trip ok", "ChaCha20-Poly1305: round trip ok",
		"weaker-cost hash needs upgrade=true", "--- Strings ---", "Slug: xin-chao-viet-nam-2026",
		"--- Context values ---", "--- Slices ---", "--- Graceful shutdown ---",
		"Closing database...", "Register after shutdown panics: true",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output is missing %q:\n%s", want, out.String())
		}
	}
}

func TestHooksRunInReverseOrder(t *testing.T) {
	var out bytes.Buffer
	if err := runHookSemantics(&out); err != nil {
		t.Fatalf("runHookSemantics() error = %v", err)
	}
	text := out.String()
	last := -1
	for _, hook := range []string{"hook 3:", "hook 2:", "hook 1:", "hook 0:"} {
		index := strings.Index(text, hook)
		if index <= last {
			t.Fatalf("%s ran out of order:\n%s", hook, text)
		}
		last = index
	}
}

// Examples must not leak secrets, as the README promises.
func TestExampleDoesNotPrintSecrets(t *testing.T) {
	var out bytes.Buffer
	if err := runCryptExample(&out); err != nil {
		t.Fatalf("runCryptExample() error = %v", err)
	}
	if strings.Contains(out.String(), "$argon2id$") {
		t.Fatalf("password hash printed:\n%s", out.String())
	}
}
