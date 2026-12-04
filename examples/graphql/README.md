# GraphQL Web Example

A shared bounded GraphQL core runs on net/http, Fiber, Gin and Echo.

```powershell
go run ./examples/graphql -stack=nethttp
# Local Playground + introspection:
go run ./examples/graphql -stack=nethttp -development
```

Stacks: nethttp, fiber, gin, echo. The endpoint is
`http://localhost:3000/query`. Playground at `/` exists only with
`-development`. HTTP GET queries are disabled by default; Playground uses POST.

Run the query in another PowerShell terminal while the server is running:

```powershell
$body = @{ query = '{ posts(first: 2, offset: 0) { id title author { id name } } }' } | ConvertTo-Json -Compress
$response = Invoke-RestMethod -Method Post -Uri http://localhost:3000/query -ContentType application/json -Body $body
$response | ConvertTo-Json -Depth 10
```

`Invoke-RestMethod` deserializes JSON into PowerShell objects. Its default table
view may display `@{posts=System.Object[]}` for nested arrays; this does not mean
the response is empty. `ConvertTo-Json -Depth 10` shows the full nested response.
This query returns posts 101 and 102, both authored by Alice. For a readable table:

```powershell
$response.data.posts | Select-Object id, title, @{Name='author'; Expression={$_.author.name}} | Format-Table -AutoSize
```

```text
 id title               author
 -- -----               ------
101 Alice's First Post  Alice
102 Alice's Second Post Alice
```

Check `$response.errors` for GraphQL failures, even when HTTP returns 200. The JSON
view above includes both `data` and `errors`, if present.

## What the example covers

| Feature | Where |
| --- | --- |
| Queries with pagination and list-cost complexity | `users`, `posts`, `graph/loaders.go` (`ListCost`) |
| Request-scoped DataLoaders, both directions batched | `graph/loaders.go`, `User.posts`, `Post.author` |
| Nullable lookup: `ErrNotFound` becomes `null` | `user(id)` resolver |
| `ErrNotFound` left as a public `NOT_FOUND` error | `Post.author` for a post whose author is missing |
| Authentication before the core, shared by all four stacks | `auth.go` (`optionalAuth`) |
| Identity from the verified token, never an argument | `me`, `createPost`, `graph/auth.go` (`callerID`) |
| Mutation with validation, authorization, loader `Clear` | `createPost` |
| Public 4xx errors vs masked 5xx | `UNAUTHENTICATED`, `BAD_USER_INPUT`, `FORBIDDEN` |
| Dev-only token endpoint | `POST /dev/token?user=1` (needs `-development` and a secret) |

### Authentication

Set `AUTH_JWT_SECRET` (at least 32 characters) to enable tokens. Without it the
API serves anonymous requests only and rejects any request that sends a token.
Anonymous callers can read public data; `me` and `createPost` return
`UNAUTHENTICATED`. A request with an invalid or expired token gets HTTP 401 and is
never treated as anonymous.

```powershell
$env:AUTH_JWT_SECRET = 'replace-with-at-least-32-random-characters'
go run ./examples/graphql -stack=nethttp -development

# In another terminal: mint a development token for user 1 (Alice), then call the API.
$token = (Invoke-RestMethod -Method Post 'http://localhost:3000/dev/token?user=1').access_token
$body = @{ query = 'mutation { createPost(title: "Hello") { id title author { name } } }' } | ConvertTo-Json -Compress
Invoke-RestMethod -Method Post http://localhost:3000/query -ContentType application/json -Body $body -Headers @{ Authorization = "Bearer $token" } | ConvertTo-Json -Depth 10
```

`/dev/token` signs a token for any user ID, so it exists only with `-development`.
The server listens on every interface (`:3000`): with `-development`, run it on
a trusted local machine only. Never ship a token endpoint like it. The example stores posts in memory and
resets on restart.

All list fields accept first (default 20, range 1..100) and offset
(default 0, non-negative). Invalid pagination is a public BAD_USER_INPUT error.
List costs multiply child complexity with overflow protection. The in-memory
service demonstrates bounded output; real database services should apply
pagination in their query, not load all rows first.

The core's RequestSetup creates a typed Users/PostsByAuthor loader container on
every request, using the core deadline. Both relationship directions batch.
Loader identity and caches never cross requests. The example does not log
backend queries, so IDs are not exported.

The example dataset is public and does not authenticate users. Before adapting
it to protected data, wrap the endpoint in the repository auth middleware,
then principal-based rate limiting, then authorize tenant/object access in
resolvers. See the [module wiring guide](../../graphql/README.md).
All hosting stacks set read/write/idle limits; Fiber also sets BodyLimit before
fasthttp buffering. Deadline cancellation requires cooperative backend code.

Regenerate after schema changes, without manually editing generated outputs:

```powershell
# From examples/graphql:
go run github.com/99designs/gqlgen generate
```

The config disables automatic module tidy to preserve unrelated library
dependencies. gqlgen stays pinned to the version in the root go.mod.

## Best Practices

- Take identity from the verified token, never from an argument. Order: auth middleware, principal-based rate limit, then tenant and object authorization in resolvers.
- Never ship a token endpoint like `/dev/token`; it exists only with `-development`.
- Apply pagination in the query, not after loading all rows. Keep list costs and complexity limits.
- Return public 4xx errors and mask 5xx; keep loader caches request-scoped.
- Set read, write and idle limits on every host stack; deadline cancellation needs cooperative backend code.
