# Cron examples

Run any mode from the repository root:

```sh
# Named local job: AddJob(JobConfig{Run: func(context.Context) error}).
go run ./examples/cron -mode=local

# Recommended service wiring: foundation.App owns signals and shutdown order and
# the scheduler is one component. No Redis needed; -stop-after ends it unattended.
go run ./examples/cron -mode=foundation -stop-after=5s

# Redis must be available at localhost:6379. Run in several terminals to
# exercise AddDistributedJob(DistributedConfig{Run: ...}, redisLock).
go run ./examples/cron -mode=distributed
```

The `local` and `distributed` modes use `NewScheduler`, register jobs with checked
errors, call `Start` and finish with `Shutdown(ctx)` on their own signal handler,
which suits a standalone program. A service should use the `foundation` mode,
where `foundation.App.Run` calls `Start` and `Shutdown`; never combine both. Every callback receives a context and returns an
error; there are no alternate callback or shutdown APIs.

The distributed example uses a renewable execution lease, schedule-slot markers,
UTC, a service/environment namespace, a context-aware callback and an error
observer. It reads `ExecutionFromContext(ctx)` to show an occurrence-based
idempotency key; a real business write must enforce that key in its database.
The lease TTL can exceed the cron interval; it is renewed while work continues. Busy executions skip later invocations rather than queueing them.

For an isolated Redis endpoint/namespace, add
`-redis-addr=127.0.0.1:6380 -namespace=reports:testing`.

Both examples handle SIGINT and SIGTERM with `Shutdown(ctx)` before dependencies
close. Interrupting an active job logs `status=canceled` at INFO, keeps the
cancellation error available to observers and does not report a business failure.
If the grace period expires, the example continues waiting to avoid closing
Redis under a running callback; the process supervisor sets any hard kill deadline.

Distributed scheduling is best effort. Write business operations with idempotency
keys; lease/slot markers do not provide exactly-once delivery, durable retries or
catch-up after downtime. See [the module contract](../../cron/README.md) for
retention, cancellation, rollout and Redis failure limitations.

## Best Practices

- In a service use the `foundation` mode: `foundation.App` owns `Start` and `Shutdown`. Never combine it with your own signal handling.
- Check the error from every `AddJob` / `AddDistributedJob`; callbacks take a context, return an error and must honor cancellation.
- Distributed jobs are best effort: enforce the `ExecutionFromContext` idempotency key in your database, not in the lease.
- Use UTC and a namespace per service and environment so different deployments never share lease keys.
- Shut down the scheduler before closing Redis or any dependency a callback uses.
