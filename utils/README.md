# Utils

Production-oriented helpers that complement the Go standard library. The module
contains focused packages for cryptography, context values, graceful shutdown,
slice transformations, and strings.

## Cryptography

`utils/crypt` exposes authenticated encryption only. Ciphertext contains a
random nonce prefix and must be stored together with the AAD needed to decrypt
it.

```go
key, err := crypt.GenerateKey32()
if err != nil {
	return err
}

aad := []byte("tenant:example")
ciphertext, err := crypt.EncryptAESGCM(key, []byte("secret"), aad)
if err != nil {
	return err
}
plaintext, err := crypt.DecryptAESGCM(key, ciphertext, aad)
if err != nil {
	return err
}
```

`EncryptChaCha20` and `DecryptChaCha20` provide the same contract with
ChaCha20-Poly1305. Both ciphers share one implementation, so they behave the
same. Match failures with `errors.Is`:

| Error | Cause |
| --- | --- |
| `crypt.ErrInvalidKeySize` | The key is not exactly 32 bytes. |
| `crypt.ErrCiphertextTooShort` | The input is shorter than the 12-byte nonce. |
| `crypt.ErrAuthenticationFailed` | Wrong key, wrong AAD, or modified data. |

`GenerateKey32`, `GenerateRandomBytes` and `GenerateRandomString` (hex, twice
the byte length) use `crypto/rand`. A negative length returns
`crypt.ErrInvalidLength`.

Passwords use Argon2id with bounded parsing and OWASP's 19 MiB, two-iteration,
single-lane baseline:

```go
encoded, err := crypt.HashPassword(password)
if err != nil {
	return err
}
match, err := crypt.VerifyPassword(password, encoded)
if err != nil {
	return err // malformed or unsupported stored hash
}
```

After a successful login, call `PasswordHashNeedsUpgrade` and re-hash when it
returns true. Fast digest helpers are available for checksums and signatures:
`HashSHA256`, `HashSHA512`, `HashSHA3_256`, and `HashBLAKE2b`. They are not
password hash functions.

The module has no AES-CBC, MD5 or SHA-1 helpers.

## Context values

`utils/ctxkey` keeps `context.Context` keys private and exposes accessors for
user ID, client IP, request ID, user information, auth claims, and DataLoader.

```go
ctx = ctxkey.SetRequestID(ctx, "req-123")
requestID, ok := ctxkey.GetRequestID(ctx)
```

Gin, Echo, and Fiber local stores require string keys. Use
`ctxkey.LocalUserInfo` and `ctxkey.LocalAuthClaims` for those stores; these are
separate from the private context keys.

## Graceful shutdown

`utils/graceful` runs hooks once in reverse registration order. All hooks share
one timeout. Errors and recovered hook panics are joined and returned to the
caller; a panic becomes an error with a bounded message.

```go
shutdown := graceful.NewShutdown(15 * time.Second)
shutdown.Register(func(ctx context.Context) error {
	return server.Shutdown(ctx)
})
shutdown.Register(func(ctx context.Context) error {
	return database.Close()
})

if err := shutdown.Wait(); err != nil {
	return fmt.Errorf("shutdown: %w", err)
}
```

`WaitContext` also begins shutdown when its parent context is canceled.
`Execute` starts shutdown programmatically. Repeated or concurrent calls return
the result of the first execution. Hooks must honor context cancellation;
shutdown cannot forcibly stop a blocking function.

Signal handling is released as soon as the first SIGINT or SIGTERM arrives, so a
second signal uses Go's default behavior and ends the process. One hook that
ignores its context therefore cannot block the process forever.

Use `graceful` only in standalone programs. A service built on `foundation.App`
must not use it, because Foundation owns the lifecycle and signals.

## Slices and strings

`utils/slice` provides stable `Unique`, `Filter`, and `Map`. It preserves nil
inputs. Use the standard library `slices` package for `Contains`, sorting, and
other standard operations, and the standard library `maps` package for maps.

```go
unique := slice.Unique([]int{3, 1, 3, 2})
even := slice.Filter(unique, func(value int) bool { return value%2 == 0 })
labels := slice.Map(even, strconv.Itoa)
```

`utils/str.Random` returns a cryptographically secure alphanumeric string.
The `error` result only reports a negative length: since Go 1.24 `crypto/rand`
never returns an error and crashes the process if the system entropy source
fails, so the `crypt` and `str` helpers have no error path for it.

```go
referenceID, err := str.Random(16)
if err != nil {
	return err
}
slug := str.Slugify("Xin chào Việt Nam")
```

Negative random lengths return `str.ErrInvalidLength`. `Slugify` transliterates
Unicode text using `github.com/gosimple/slug`.

## Examples

[`examples/utils`](../examples/utils/README.md) is a runnable program with one
file per package. It covers each success path and the failures callers must
handle, and has a test:

```bash
go run ./examples/utils
go test -race -count=1 ./utils/... ./examples/utils
```
