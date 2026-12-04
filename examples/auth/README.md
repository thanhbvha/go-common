# Auth Examples

This directory contains runnable examples for the policy-driven auth API. One
binary exposes six demos:

| Demo | Shows | Needs |
| --- | --- | --- |
| `standard` | Login, authentication and role authorization on net/http, Fiber, Gin or Echo | JWT secret |
| `encrypted` | AES-256-GCM payload with cookie-bound AAD, plus role authorization | JWT secret, AES key |
| `sessions` | **Recommended Redis setup**: refresh rotation with retry grace, access tokens bound to a session, "your devices", logout and logout-all, per-user session limit | JWT secret, Redis |
| `generic` | Application-defined claims with session revocation and a custom authorization policy | JWT secret, Redis |
| `jwks` | Asymmetric signing: an identity service signs with RS256, an API verifies through a JWKS URL and holds no secret | nothing (self-contained) |
| `rotation` | Static keyrings, runtime key reload, public-key readers for encrypted tokens | Signing and AES keys |

Every HTTP demo listens on `http://localhost:3000`. The tests in
`examples_test.go` run the same flows against in-memory Redis and a local TLS
server, so `go test ./examples/auth` needs no external service.

The demo identities are fixed: `?user=alice` is an `admin`, `?user=bob` is a
plain `user`. A real service verifies credentials and reads the role from its
identity store; never let a request choose its own identity or role.

## Prerequisites

Use randomly generated secrets. HS256 signing keys must contain at least 32
bytes. AES-256 keys must contain exactly 32 bytes.

Bash:

```bash
export AUTH_JWT_SECRET="$(openssl rand -base64 48)"
export AUTH_AES_KEY="$(openssl rand -base64 24)"
```

PowerShell:

```powershell
function New-Secret($n) { $b = New-Object byte[] $n; [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($b); [Convert]::ToBase64String($b) }
$env:AUTH_JWT_SECRET = New-Secret 48
$env:AUTH_AES_KEY = New-Secret 24
```

Generate a new value per environment and load deployed keys from a secret
manager; never reuse or commit demo keys.

## Issuer and audience are required

Every manager needs `Issuer` and at least one `Audience`. They stop a token
minted for another service, or for another purpose such as password reset, from
being accepted here when both share a key. A deployment with exactly one
purpose can opt out with `AllowUnboundTokens: true`; otherwise construction
fails with `auth.ErrIssuerAudienceRequired`.

## Standard JWT, adapters and roles

> **Demo only:** `/login?user=...` issues a token with no password, so anyone
> who can reach the port can sign in as `alice` (admin). Run it on localhost
> only and never deploy this login handler.

```bash
go run ./examples/auth -demo=standard -stack=nethttp   # or fiber, gin, echo
```

```bash
ALICE=$(curl -fsS -X POST 'http://localhost:3000/login?user=alice' | jq -r .access_token)
BOB=$(curl -fsS -X POST 'http://localhost:3000/login?user=bob' | jq -r .access_token)

curl -i http://localhost:3000/api/profile                          # 401, WWW-Authenticate: Bearer
curl -i http://localhost:3000/api/profile -H "Authorization: Bearer $BOB"    # 200
curl -i http://localhost:3000/api/admin   -H "Authorization: Bearer $BOB"    # 403
curl -i http://localhost:3000/api/admin   -H "Authorization: Bearer $ALICE"  # 200
```

Authentication and authorization are two steps:

```go
authenticate := nethttpauth.Middleware(manager)      // proves who the caller is
adminOnly := nethttpauth.RequireRole("admin")        // decides what they may do
mux.Handle("GET /api/admin", authenticate(adminOnly(handler)))
```

- No token, or a bad one: `401` with `WWW-Authenticate: Bearer`.
- Authenticated but not allowed: `403 Forbidden`, with no hint of the required role.
- `RequireRole` mounted without an authentication middleware before it fails
  closed (`401`), as does a policy written for the wrong identity type (`403`).
- The middleware constructors panic on a nil manager, validator or policy, so
  a wiring mistake stops the process at startup.

`RequireRole` only checks the role. Whether this user may touch this particular
record is a per-object check that belongs in the handler, using the verified
identity from the context.

For custom claims, `Authorize` takes any policy over the stored type:

```go
nethttpauth.Authorize(func(c *MyClaims) bool { return auth.RoleAllowed(c.Role, "admin") })
```

## Encrypted JWT with required AAD

```bash
go run ./examples/auth -demo=encrypted
curl -fsS -c /tmp/go-common-auth.cookies -X POST 'http://localhost:3000/login?user=alice' -o /tmp/login.json
TOKEN=$(jq -r .access_token /tmp/login.json)
curl -fsS -b /tmp/go-common-auth.cookies http://localhost:3000/api/profile -H "Authorization: Bearer $TOKEN"
```

Login stores a random session binding in an HttpOnly, SameSite=Strict cookie.
`auth.RequireAAD` validates the binding before decryption, so a token presented
without its cookie, or with another session's cookie, is rejected. The
localhost cookie uses `Secure=false`; deployed HTTPS applications must set
`Secure=true`. This format is an application-specific encrypted JWT, not
standard JWE.

## Sessions (recommended for Redis deployments)

```bash
docker run --rm -p 6379:6379 redis:7-alpine
export AUTH_REDIS_ADDR='127.0.0.1:6379'      # AUTH_REDIS_PASSWORD is optional
go run ./examples/auth -demo=sessions
```

```bash
LOGIN=$(curl -fsS -X POST 'http://localhost:3000/login?user=alice')
ACCESS=$(jq -r .access_token <<<"$LOGIN"); SID=$(jq -r .session_id <<<"$LOGIN"); REFRESH=$(jq -r .refresh_token <<<"$LOGIN")

curl -fsS http://localhost:3000/api/profile  -H "Authorization: Bearer $ACCESS"
curl -fsS http://localhost:3000/api/sessions -H "Authorization: Bearer $ACCESS"   # your devices

curl -fsS -X POST http://localhost:3000/refresh -H 'Content-Type: application/json' \
  -d "{\"session_id\":\"$SID\",\"refresh_token\":\"$REFRESH\"}"

curl -i -X POST http://localhost:3000/logout     -H "Authorization: Bearer $ACCESS"   # this session
curl -i -X POST http://localhost:3000/logout-all -H "Authorization: Bearer $ACCESS"   # every session
```

The pieces, and why each is there:

- **`RevocationBySession: true`** puts `UserInfo.SessionID` in the token and asks
  the session store about it on every request, so logout, replay detection and
  `RevokeSubject` reject existing access tokens immediately. Without it the
  checker is asked about the random per-token `jti`, which a session store does
  not know.
- **Refresh grace (default 10s).** A refresh whose response was lost, or two tabs
  refreshing together, is retried instead of logging the user out. Reusing a
  consumed token after the window still revokes the whole session. Set
  `GracePeriod: -1` to forbid any reuse.
- **Fixed-size replay history.** A session remembers its last 8 consumed tokens
  however often it rotates, so it lives until its absolute expiry. Older tokens
  are rejected as invalid without revoking the session. `MaxRotations` is
  optional (zero means unlimited).
- **`MaxSessionsPerSubject`** ends the session that would expire first when a
  user exceeds the limit. `ListSessions` and `RevokeSubject` serve "your
  devices" and "sign out everywhere" (password change, suspected theft).
- **`auth.HTTPStatus(err)`** maps any auth or session error to a status: a Redis
  outage is `503` (the client keeps its token and retries), a bad, replayed or
  exhausted refresh token is `401`. Without it a Redis blip looks like a bad
  credential and clients discard working sessions.
- **Rate limits fail closed.** Login and refresh use a Redis quota; if Redis is
  down they refuse instead of running unthrottled.
- On refresh, the role is read again from the identity store rather than copied
  from the old token, so a role change takes effect at the next refresh.

Serialize or retry-with-backoff refresh calls from a client; the grace window is
a safety net, not a licence for parallel refreshes.

## Generic claims

```bash
go run ./examples/auth -demo=generic     # same Redis setup and endpoints as above
```

Use this when your tokens carry application-defined claims. Because the manager
cannot know which field names the session, you supply `TokenID`; the checker is
asked about that value. Prefer the `sessions` demo when `auth.UserInfo` is
enough. This demo also shows an `Authorize` policy written against custom
claims.

## JWKS: verify without holding a secret

```bash
go run ./examples/auth -demo=jwks
```

Everything runs in one process to keep the demo self-contained. In production
they are separate deployments:

| Service | Holds | Does |
| --- | --- | --- |
| Identity service | RS256 private key | Signs tokens; publishes the public key at `/.well-known/jwks.json` |
| API service | nothing secret | `auth.NewJWKSKeyProvider(ctx, auth.JWKSOptions{URL: ...})`, verifies tokens |

A compromised API service cannot forge tokens, and keys rotate at the identity
service without redeploying the API. Behaviour worth knowing:

- The URL must be `https`, carry no credentials, and come from configuration.
  **Never** derive it from a request or a token's `jku`/`x5u` header. Redirects
  are refused, and responses are capped at 1 MiB and 100 keys.
- A token whose `kid` is unknown triggers at most one refetch per
  `MinRefreshInterval` (30s), so forged `kid`s cannot make the service hammer the
  endpoint. A key published right now may be rejected for up to that long: publish
  a new key before the identity service starts signing with it.
- If the endpoint is unreachable the last good key set keeps serving until
  `MaxStale` (24h), then validation fails with `503`, so a withdrawn key is not
  trusted forever.
- The provider is verification-only: `GenerateToken` on a manager built on it fails.
- Tokens from a third-party IdP must still carry `exp`, `iat`, `nbf`, `sub` and
  `jti`, and the manager reads the role from `user_info.role`. For an IdP with
  other claim names, use `GenericManager` with your own claims type and
  `Authorize`.

A PEM private key in a `StaticKeyProvider` is enough to sign with RS256, ES256
(P-256) or EdDSA; the algorithm follows the key. A token whose `alg` does not
match the key its `kid` names is rejected, which blocks the "HMAC signed with the
public key" attack.

## Key rotation

```bash
export AUTH_SIGNING_KEY_V1="$(openssl rand -base64 48)"
export AUTH_SIGNING_KEY_V2="$(openssl rand -base64 48)"
export AUTH_ENCRYPTION_KEY_V1="$(openssl rand -base64 24)"
export AUTH_ENCRYPTION_KEY_V2="$(openssl rand -base64 24)"
go run ./examples/auth -demo=rotation
```

The demo runs three scenarios without a server:

1. **Static keyrings.** Tokens issued under v1 still verify after the active key
   moves to v2. Roll out in two steps: deploy a keyring that contains v2 but
   keeps v1 active, then switch the active ID, so every instance can verify v2
   before any instance issues it.
2. **`ReloadableKeyProvider`.** The active key changes at runtime with no
   restart. It caches the keyring and reloads it every TTL, so the secret store
   is never on the request path; if a reload fails it keeps serving the last good
   keyring. Startup fails if the first load fails.
3. **Public-key readers for encrypted tokens.** The issuer signs with an Ed25519
   private key; a reader holds the public key and the AES key, can decrypt and
   verify, and cannot sign. Payloads are still protected by the shared AES key:
   public-key encryption (JWE) is not supported.

Remove historical keys only after every token they signed or encrypted has
expired, and never reuse a key ID for different key material. AES-GCM uses
random 96-bit nonces, so a process refuses to encrypt with one key more than
2^32 times (`ErrKeyUsageExceeded`); the count is per process, so rotate
encryption keys well within that across the whole fleet.

## Production checklist

- Load keys from a secret manager or KMS; do not hardcode or log them.
- Configure `Issuer`, `Audience`, `MaxLifetime`, size limits and revocation.
- Prefer the context-aware methods when key or revocation providers do I/O.
- Use TLS and keep bearer and refresh tokens out of URLs and ordinary logs.
- Keep access tokens short-lived and let revocation failures fail closed.
- Map errors with `auth.HTTPStatus` in login and refresh handlers too.
- Use `HttpOnly`, `Secure`, explicit `SameSite` and narrow `Path` on cookies.
- Add CSRF protection and abuse controls to real login, refresh and logout endpoints.
- Run the `-tags=integration` Redis tests before relying on the session scripts
  in Redis Cluster.

See the package-level [auth documentation](../../auth/README.md) for the API.

## Best Practices

- **Identity comes from a verified credential**, never from a query string, body or header the caller controls. The `?user=` login in these demos is for local use only.
- Always set `Issuer`, `Audience` and `MaxLifetime`; keep access tokens short-lived and let revocation failures fail closed.
- On Redis deployments start from the `sessions` demo: `RevocationBySession: true`, refresh rotation with grace, and `MaxSessionsPerSubject`.
- Map errors with `auth.HTTPStatus` in login and refresh handlers too, so a backend outage is `503` and a bad credential is `401`.
- Run `RequireRole` / `Authorize` after an authentication middleware, and check access to the specific object in the handler.
- Load keys from a secret manager or KMS. Never log, hardcode or put bearer/refresh tokens in URLs. A JWKS URL comes from configuration only.
- Rotate in two steps (publish the new key, then switch the active ID) and never reuse a key ID for different key material.
- Cookies need `HttpOnly`, `Secure`, explicit `SameSite` and a narrow `Path`; add CSRF protection to real endpoints.
