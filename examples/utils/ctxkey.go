package main

import (
	"context"
	"fmt"
	"io"

	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

type exampleUser struct{ Name string }

func runContextExample(w io.Writer) {
	fmt.Fprintln(w, "\n--- Context values ---")
	ctx := context.Background()
	if _, ok := ctxkey.GetRequestID(ctx); !ok {
		fmt.Fprintln(w, "Empty context: no request ID (found=false)")
	}

	ctx = ctxkey.SetUserID(ctx, "user_999")
	ctx = ctxkey.SetClientIP(ctx, "203.0.113.7")
	ctx = ctxkey.SetRequestID(ctx, "req-abcd-1234")
	// UserInfo, AuthClaims and DataLoader are stored as any: assert the concrete type you stored.
	ctx = ctxkey.SetUserInfo(ctx, exampleUser{Name: "An"})

	userID, _ := ctxkey.GetUserID(ctx)
	clientIP, _ := ctxkey.GetClientIP(ctx)
	requestID, _ := ctxkey.GetRequestID(ctx)
	fmt.Fprintf(w, "User ID: %s, client IP: %s, request ID: %s\n", userID, clientIP, requestID)
	if info, ok := ctxkey.GetUserInfo(ctx); ok {
		user, isUser := info.(exampleUser)
		fmt.Fprintf(w, "User info: %+v (type ok: %v)\n", user, isUser)
	}
	_, hasClaims := ctxkey.GetAuthClaims(ctx)
	fmt.Fprintf(w, "Auth claims set: %v\n", hasClaims)

	// Keys are private typed values, so a plain string key from another package cannot collide.
	type foreignKey string
	ctx = context.WithValue(ctx, foreignKey("request_id"), "other-package")
	requestID, _ = ctxkey.GetRequestID(ctx)
	fmt.Fprintf(w, "Request ID after a foreign \"request_id\" key: %s\n", requestID)

	// Gin, Echo and Fiber stores need string keys, so those names are exported as constants.
	fmt.Fprintf(w, "Framework local keys: %q, %q\n", ctxkey.LocalUserInfo, ctxkey.LocalAuthClaims)
}
