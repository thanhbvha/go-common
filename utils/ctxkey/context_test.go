package ctxkey

import (
	"context"
	"testing"
)

func TestRequestIDRoundTrip(t *testing.T) {
	ctx := SetRequestID(context.Background(), "request-123")
	got, ok := GetRequestID(ctx)
	if !ok || got != "request-123" {
		t.Fatalf("GetRequestID() = %q, %v", got, ok)
	}
}

func TestUserInfoRoundTrip(t *testing.T) {
	want := struct{ ID string }{ID: "user-123"}
	ctx := SetUserInfo(context.Background(), want)
	got, ok := GetUserInfo(ctx)
	if !ok || got != want {
		t.Fatalf("GetUserInfo() = %#v, %v", got, ok)
	}
}

func TestAuthClaimsRoundTrip(t *testing.T) {
	want := struct{ ID string }{ID: "token-123"}
	ctx := SetAuthClaims(context.Background(), want)
	got, ok := GetAuthClaims(ctx)
	if !ok || got != want {
		t.Fatalf("GetAuthClaims() = %#v, %v", got, ok)
	}
}

// Every key is set at once, so a duplicated or swapped key shows up as a wrong value.
func TestAllKeysAreIndependent(t *testing.T) {
	ctx := context.Background()
	ctx = SetUserID(ctx, "user")
	ctx = SetClientIP(ctx, "10.0.0.1")
	ctx = SetRequestID(ctx, "request")
	ctx = SetUserInfo(ctx, "info")
	ctx = SetAuthClaims(ctx, "claims")
	ctx = SetDataLoader(ctx, "loader")

	strings := map[string]func(context.Context) (string, bool){
		"user": GetUserID, "10.0.0.1": GetClientIP, "request": GetRequestID,
	}
	for want, get := range strings {
		if got, ok := get(ctx); !ok || got != want {
			t.Errorf("string getter for %q = %q, %v", want, got, ok)
		}
	}
	anys := map[string]func(context.Context) (any, bool){
		"info": GetUserInfo, "claims": GetAuthClaims, "loader": GetDataLoader,
	}
	for want, get := range anys {
		if got, ok := get(ctx); !ok || got != want {
			t.Errorf("any getter for %q = %v, %v", want, got, ok)
		}
	}
}

func TestGettersReportMissingValues(t *testing.T) {
	ctx := context.Background()
	if _, ok := GetUserID(ctx); ok {
		t.Error("GetUserID() ok on empty context")
	}
	if _, ok := GetClientIP(ctx); ok {
		t.Error("GetClientIP() ok on empty context")
	}
	if _, ok := GetDataLoader(ctx); ok {
		t.Error("GetDataLoader() ok on empty context")
	}
}

func TestStringContextKeysDoNotCollide(t *testing.T) {
	type externalKey string
	ctx := context.WithValue(context.Background(), externalKey("request_id"), "external")
	ctx = SetRequestID(ctx, "internal")

	if got, _ := GetRequestID(ctx); got != "internal" {
		t.Fatalf("GetRequestID() = %q", got)
	}
	if got := ctx.Value(externalKey("request_id")); got != "external" {
		t.Fatalf("external context value = %v", got)
	}
}
