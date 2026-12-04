# Web API Example

The example exposes the same validated `POST /users` endpoint on standard
`net/http`, Fiber, Gin, and Echo.

```powershell
go run ./examples/web -stack=nethttp
```

Valid stacks are `nethttp`, `fiber`, `gin`, and `echo`; each listens on port
3000 and uses the same response envelope.

```powershell
Invoke-RestMethod -Method Post http://localhost:3000/users -ContentType application/json -Body '{"name":"Alice Smith","email":"alice@example.com"}'
```

Middleware order is request ID, access logger, recovery, telemetry, then the
application handler. The response contains a non-secret demonstration
`reference_id`; it does not generate or return credentials.

Every error uses the same envelope, with `status` and `request_id`:

```powershell
Invoke-RestMethod -Method Post http://localhost:3000/users -ContentType application/json -Body 'not json'
# {"code":400,"status":"BAD_REQUEST","message":"Invalid input data","request_id":"..."}
```

A validation failure lists each violation with its JSON field path, the rule
and the rule parameter (never the submitted value):

```powershell
Invoke-RestMethod -Method Post http://localhost:3000/users -ContentType application/json -Body '{"name":"Al","email":"bad"}'
# {"code":400,"message":"Validation failed","errors":[
#   {"field":"name","tag":"min","param":"3","message":"Field name failed min validation"},
#   {"field":"email","tag":"email","param":"","message":"Field email failed email validation"}],"request_id":"..."}
```

All launchers use the struct-based graceful shutdown coordinator. Press Ctrl+C
to stop the selected server and telemetry provider cleanly.

## Best Practices

- Validate every request body with `web/validator`; return the standard envelope and never echo submitted values.
- Do not return raw errors to clients; wrap them with `xerrors` so details stay in the logs.
- Keep the middleware order: request ID, access logger, recovery, telemetry, handler.
- Stop through the graceful coordinator so the server and telemetry flush cleanly.
