# Auth (v2)

`auth` provides JWT signing (HS256, RS256, ES256, EdDSA), encrypted payloads, key
rotation and JWKS, revocation, role authorization and a Redis session store. It has no HTTP framework dependency; middleware lives
under `auth/middleware/{nethttp,fiber,gin,echo}`.

## JWT policy

```go
manager, err := auth.NewManagerWithOptions(auth.ManagerOptions{
    SecretKey: os.Getenv("AUTH_JWT_SECRET"), // at least 32 bytes
    Issuer: "identity-service",           // required, with Audience, unless AllowUnboundTokens
    Audience: []string{"orders-api"},
    MaxLifetime: 15 * time.Minute,
    Leeway: 30 * time.Second,
    Revocation: revocations, // optional auth.RevocationChecker
})
if err != nil { return err }
token, err := manager.GenerateTokenContext(ctx, auth.UserInfo{ID: "user-1"}, 15*time.Minute)
claims, err := manager.ValidateTokenContext(ctx, token)
```

All managers require `kid`, `exp`, `iat`, `nbf`, `sub`, and a nonempty `jti`.
Validation accepts only HS256, RS256, ES256 and EdDSA, and only the algorithm that
matches the key `kid` names (so a public key cannot be used as an HMAC secret).
It enforces the configured issuer, all expected audiences, lifetime and size limits, and propagates revocation
backend errors. Revocation dependency failures preserve both
`errors.Is(err, auth.ErrAuthBackendUnavailable)` and the underlying cause.
All HTTP adapters return a generic 503 for this sentinel; invalid, expired,
and revoked credentials remain 401. Custom ContextTokenValidator implementations
can wrap the same sentinel to identify their dependency outages without exposing
the cause. Default limits are 16 KiB encoded token and 8 KiB payload.
Issuance rejects missing identities and nonpositive/over-policy lifetimes.

`GenerateToken`/`ValidateToken` are convenience methods for local providers;
use the context methods when keys or revocation require I/O. Key lookup requires a `kid`.

Keyrings are immutable copies:

```go
keys, err := auth.NewStaticKeyProvider("current", map[string][]byte{
    "previous": previousKey,
    "current": currentKey,
})
// Pass SigningKeys: keys instead of SecretKey.
```

A PEM private key (PKCS#8, PKCS#1 or SEC1) selects RS256 (2048 bits or more),
ES256 (P-256) or EdDSA automatically; a PEM public key makes a verify-only
manager. `ReloadableKeyProvider` rotates keys at runtime without a restart, and
`JWKSKeyProvider` verifies against a configured https JWKS URL (verification-only;
redirects refused, unknown-`kid` refetches rate-limited, stale keys fail closed).

Retain old key IDs until their tokens expire. Never reuse a key ID for different
key material. Implement `KeyProvider` for a secret manager or KMS; methods must
be concurrency-safe and honor their context.

## Encrypted payloads

`NewEncryptedManagerWithOptions` applies the same policy, with `AESKey` (exactly
32 bytes), optional `EncryptionKeys`, and `AADPolicy`. Set `auth.RequireAAD` when
binding tokens to session data. `auth.AADContext.Bytes()` encodes an unambiguous
binding; supply identical AAD during issuance and validation.

The encrypted format is version 1, carries `kid` and signed `ekid`, and combines
a signature (any algorithm above) with AES-256-GCM. A reader can hold only the
public key plus the AES key. A process refuses to encrypt more than 2^32 times
with one key (`ErrKeyUsageExceeded`); rotate `EncryptionKeys` well within that. It is application-specific and is not JWE. TLS, secure
storage, CSRF controls, and authorization remain application responsibilities.

Generic encrypted payloads use the same encryption and claim engine:

```go
manager, err := auth.NewGenericEncryptedManagerWithOptions(
    auth.GenericEncryptedManagerOptions[MyPayload]{
        EncryptedManagerOptions: auth.EncryptedManagerOptions{
            SigningKeys: signingKeys, EncryptionKeys: encryptionKeys,
            Issuer: "identity", Audience: []string{"api"},
            MaxLifetime: time.Hour, AADPolicy: auth.RequireAAD,
        },
        Subject: func(value MyPayload) (string, error) { return value.UserID, nil },
    },
)
token, err := manager.GenerateTokenContext(ctx, payload, time.Hour, aad)
validated, err := manager.ValidateTokenContext(ctx, token, aad)
// validated.Payload and validated.RegisteredClaims retain identity/audit data.
```

## Generic signed claims and revocation

`NewGenericManagerWithOptions` supports custom `jwt.Claims` with all required
registered claims populated by the application. `TokenID` selects the revocation
key; supplying it requires a `Revocation` checker or Redis. Redis-backed JTI
revocation also requires `Namespace`; keys contain a SHA-256 digest of the ID.
Different projects/issuers must use different namespaces.

`NewGenericTokenValidator(manager, freshClaimsFactory, nil)` adapts the manager
to `GenericMiddleware`. The factory must allocate fresh claims per request.
Middleware validates with the request context and stores validated values via
`ctxkey.SetAuthClaims` and `ctxkey.SetUserInfo`. Errors returned to callers are
generic; authorization must use checked assertions and validated identity.

## Atomic refresh sessions

```go
sessions, err := auth.NewRedisSessionStore(auth.SessionStoreOptions{
    Redis: redisClient, // redis.UniversalClient, including Cluster/Sentinel
    Namespace: "orders:identity",
})
session, err := sessions.Create(ctx, userID, 7*24*time.Hour)
replacement, err := sessions.Rotate(ctx, session.ID, session.RefreshToken)
err = sessions.Revoke(ctx, session.ID)
```

Each sign-in creates an independent session ID and a 256-bit random refresh
credential. Redis stores only credential digests. Rotation consumes the old
credential and writes the replacement atomically within one Redis Cluster slot.
A replay of an already consumed credential revokes the entire session; a random
invalid credential does not revoke it. Unknown, expired, and revoked sessions
fail closed. Backend errors are returned rather than treated as valid sessions.

Session expiry is assigned once from Redis TIME and PEXPIREAT, remains identical
across rotations, and does not depend on application clock skew or reply latency. TTLs must be whole
milliseconds. A session keeps a fixed-size history of its last 8 consumed credentials, so it
lives until its absolute expiry however often it rotates. `MaxRotations` is an
optional cap (zero is unlimited). A consumed credential is still accepted for
`GracePeriod` (default 10s, `-1` disables), so a lost response or a parallel tab
retries instead of logging the user out; reusing it later revokes the session,
while credentials older than the history are rejected without revoking.
`MaxSessionsPerSubject` evicts the session expiring first, `ListSessions` lists a
user's sessions and `RevokeSubject` ends all of them.

To bind access tokens to session revocation with the built-in claims, set
`Revocation: sessions` and `RevocationBySession: true` on `Manager` or
`EncryptedManager`, and issue tokens with `UserInfo.SessionID` set to the session
ID (`GenericEncryptedManager` takes a `SessionID` extractor). With custom generic
claims, include `sid` and make `TokenID` return it. Keep a distinct random `jti`
on every access token. Expired, logged-out and replayed sessions then reject
existing access tokens immediately. The runnable generic example demonstrates
this pattern, fail-closed login/refresh rate limits, and multiple sign-ins.

Never log a refresh session/token or put credentials in query strings. Production identity endpoints
must verify credentials and load roles from an authoritative store; the example
uses an explicitly fixed demonstration identity.

## HTTP status and authorization

`auth.HTTPStatus(err)` returns 503 for dependency failures (Redis, JWKS, key
store: `ErrAuthBackendUnavailable`) and 401 otherwise; the adapters use it, and
login and refresh handlers should too, because `Create`, `Rotate` and `Revoke`
wrap Redis errors in that sentinel. Adapter 401 responses carry
`WWW-Authenticate: Bearer`. Middleware constructors panic on a nil manager,
validator or policy.

`auth.RoleAllowed` and `auth.UserHasRole` compare roles exactly (no role never
passes). Each adapter offers `RequireRole(roles...)` and `Authorize[T](policy)`,
which run after an authentication middleware: no identity gives 401, a rejected
or wrongly typed one 403, with a generic body. Authorization on a specific
object remains the handler's job.

## Verification

```sh
go test -race ./auth/... ./examples/auth
```

Tests cover strict claims, algorithm/key matching, asymmetric keys, JWKS refresh
and outage behaviour, role authorization, grace and history of refresh rotation, signing/encryption rotation, AAD,
size limits, failed revocation lookups, session replay/concurrency/expiry/budgets,
and middleware context propagation. See [examples](../examples/auth/README.md).

Real Redis contracts are available with `-tags=integration` and
`EVENTBUS_REDIS_ADDR` / `EVENTBUS_REDIS_CLUSTER_ADDRS`. Supplying a fixture makes
connection or contract failures fatal; absent modes skip. These tests validate
TIME/PEXPIREAT expiry and atomic replay behavior on standalone and Cluster.
