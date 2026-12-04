# Config example

Runnable tour of the [`config`](../../config/README.md) module:

```bash
go run ./examples/config
```

Each scenario uses its own temporary directory and environment prefix, so it is
repeatable and leaves no files behind.

| # | Scenario | Shows |
|---|----------|-------|
| 1 | YAML + environment | File values are the base; `APP_SERVER_PORT` overrides `server.port`; `Duration` and `[]string` decode from the file. |
| 2 | `.env` files | Flat names map to nested fields. With `EnvPrefix`, `APP_SERVER_PORT` in the file beats `SERVER_PORT`. A real environment variable beats the file. `LoadEnv` ignores only a missing file. |
| 3 | Environment only | `Path == ""`; nested and pointer structs bound with no file; `1m30s` and `a,b` parsed from variables. |
| 4 | Defaults and validation | Values already on the target are defaults; `Options.Validate` rejects a bad result. |
| 5 | Transactional load | A malformed value fails the load, leaves the target untouched and is not echoed in the error. |
| 6 | `Watch` hot reload | Initial snapshot, atomic file replace, rejected invalid edit while the last good snapshot keeps serving. |

## Best Practices

- Tag fields with `mapstructure`, not `json` or `yaml`. `server.read_timeout`
  becomes `SERVER_READ_TIMEOUT` (`APP_SERVER_READ_TIMEOUT` with prefix `APP`).
- Start from `config.DefaultOptions()`. The zero `Options{}` leaves environment
  binding off, and `EnvPrefix` is then ignored.
- Precedence, highest first: process environment, `.env`/YAML file, defaults
  already set on the target.
- An explicitly empty variable (`APP_NAME=`) overrides a default or file value.
- Use `,squash` to flatten an embedded struct; `mapstructure:"-"` to skip a field.
- Environment variables fill scalars, `Duration`, `[]string` (comma separated)
  and pointers to structs. A map cannot be set from one variable.
- Treat `Watch` snapshots as immutable: store the pointer in an
  `atomic.Pointer[T]`, never mutate it. Callbacks must return promptly, and
  `Close` must not be called from inside them.
- Keep real secrets out of YAML and `.env` files that are committed. Inject them
  as environment variables, and redact them before logging (see `redact`).
