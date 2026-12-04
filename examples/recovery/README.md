# Recovery example

This runnable example demonstrates two distinct panic boundaries:

1. `fibermw.Recover()` protects the Fiber request goroutine.
2. `recovery.Catch(...)` protects a background goroutine created by a handler.

Start it from the module root:

```powershell
go run ./examples/recovery/
```

Trigger an HTTP-handler panic:

```powershell
Invoke-RestMethod http://127.0.0.1:3000/panic
```

The client receives a generic HTTP 500 response containing a request ID. The
server log contains the panic type, its bounded message, and its origin file,
line, function, and bounded stack.

Trigger a background-goroutine panic:

```powershell
Invoke-RestMethod -Method Post http://127.0.0.1:3000/background
```

The request returns HTTP 202 while the goroutine's own recovery boundary records
the panic. Without the `defer recovery.Catch(...)` inside that goroutine, HTTP
middleware cannot catch its panic.

Stop the example with `Ctrl+C`; it uses an instance-scoped graceful-shutdown
coordinator to close the server.

## Best Practices

- Protect both boundaries: the HTTP middleware for the request goroutine and `defer recovery.Catch(...)` inside every goroutine you start.
- The client gets a generic 500 with a request ID; details stay in the server log.
- Never panic with private data: logged panic values are bounded but not redacted.
