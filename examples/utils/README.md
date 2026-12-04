# Utils example

One runnable program covers every public package under `utils/`. Each package has
its own file, and every example checks its errors.

| File | Package | What it shows |
| --- | --- | --- |
| `crypt.go` | `utils/crypt` | AES-256-GCM and ChaCha20-Poly1305 round trips with AAD, random nonces, and rejection of a wrong AAD, tampered data, short input and a bad key size. Argon2id hashing, `VerifyPassword`, `PasswordHashNeedsUpgrade` for login-time rehashing, and rejection of malformed or oversized hashes. SHA-256/512, SHA3-256, BLAKE2b-256, random bytes and hex tokens. |
| `str.go` | `utils/str` | Secure alphanumeric strings (`Random`, including length 0 and negative length) and Unicode `Slugify`. |
| `ctxkey.go` | `utils/ctxkey` | Request-scoped user ID, client IP, request ID, user info, auth claims and data loader. A missing value returns `found=false`, a foreign string key cannot collide, and the `Local*` constants are for Gin, Echo and Fiber stores. |
| `slice.go` | `utils/slice` | `Unique`, `Filter` and `Map`: new slices, input order kept, nil in gives nil out. Use Go's `slices` package for `Contains` and similar. |
| `graceful.go` | `utils/graceful` | LIFO hooks, joined errors, panic recovery, one shared timeout, repeat `Execute` calls, and `Register` panicking after shutdown. Then `WaitContext` for SIGINT/SIGTERM. |

Run it, then press Ctrl+C after the sections print:

```bash
go run ./examples/utils
go test -race -count=1 ./examples/utils
```

The test passes an already canceled context, so it does not wait for a signal.

## Best Practices

- Encryption keys, ciphertexts and password hashes are never printed. A test checks this.
- All encryption is authenticated. The module has no AES-CBC.
- The hash functions are for checksums and IDs. Use `HashPassword` for passwords.
- `graceful` is for standalone programs. A service built on `foundation.App` must not
  combine it with `foundation`: Foundation owns the lifecycle and signals.
- A second Ctrl+C while hooks run ends the process, so one stuck hook cannot block forever.
