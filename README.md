# Queue dashboard

This self-contained Laravel for Go package registers a queue dashboard and embeds its own views. It has no dependency on the host application's frontend. The directory can be copied into another application or extracted into a separately published Go module.

Import the package using its location in the host application. To capture database or Redis queue parameters, bind the dashboard before building the application's services:

```go
dashboard := queuedashboard.New(queuedashboard.Options{
    Path: "/ops/queues",
    Authorize: canViewQueues,
    Targets: []queuedashboard.Target{
        {Connection: "database", Queue: "default", InspectDatabase: true, CaptureCompleted: true},
    },
})
// In laravel.Options:
Packages: []laravel.Package{dashboard},
Services: laravel.BuildServices(func(env *config.Env, app *laravel.App) services.Services {
    dashboard.Bind(app)
    return services.New(env, app)
}),
```

`canViewQueues` must have the signature `func(*web.Request) bool`. The default path is `/queue-dashboard`; `Options.Path` changes it. Access is denied unless `Options.Authorize` is set to a function that returns true for the request. This one permission grants access to job parameters, failure reasons, and retry operations. These can contain sensitive data and retrying can repeat side effects: restrict access to trusted operators. Use the host application's authentication and authorization policy for production. Protect the route from public access; local environment alone is not an authorization policy. Do not disable the web middleware group's CSRF protection.

This example application permits only loopback requests in the local environment. A reverse proxy can make remote requests appear to originate from loopback, so do not expose that example configuration through a proxy or public listener.

By default the dashboard monitors the default connection's default queue. Set `Options.Targets` to monitor additional queues. An empty connection or queue selects the corresponding default. Set `InspectDatabase: true` or `InspectRedis: true` on each target to enable queued job listing for the corresponding built-in driver. The example application enables both for its default queue. Only enable inspection when the connection really uses the configured framework driver: custom drivers may override configured connections, and the framework does not expose the actual driver or its storage settings. Do not enable it for overridden connections. Other drivers cannot list active jobs through this dashboard.

The overview refreshes every 5 seconds and shows counts only when the queue driver supports them. Queued, completed, failed jobs, and batches are shown in separate tabs; each list shows 10 items per page and the selected tab and page remain active on refresh. For enabled database and Redis targets the queued tab lists pending, running, and delayed jobs. Click a job to see its parameters, state, attempts, and available timestamps. A job disappears from that list when it leaves the queue. The failed tab shows failures across all connections. Click a failure to see its parameters and failure reason, or retry it on its original connection and queue. Hidden logging context is not displayed, but parameters and error messages themselves may contain secrets. Run the framework's queue-table migration first when using database-backed queues or failed-job storage. Laravel Cloud maintains its own failure history. Worker health and other Horizon features are not implemented.

## Driver compatibility

The dashboard's full implemented functionality, including queued-job inspection and completed-job parameter capture, is available only with the framework's built-in **database** and **Redis** drivers when inspection and capture are enabled. The limitations described elsewhere in this README still apply; this is not full Horizon feature parity.

- **Amazon SQS:** Queue counts are approximate and the oldest pending time is unavailable. Queued jobs cannot be listed or inspected, and completed-job parameters are not captured. Worker completion history, database-backed failed jobs, retries, and batches remain available when configured.
- **Laravel Cloud:** Counts are approximate, with no oldest pending time, queued-job inspection, or completed-job parameter capture. Laravel Cloud stores its own failed jobs; inspect and retry those in its dashboard rather than this one. Worker completion history and database-backed batches remain available when configured.
- **Sync:** Jobs run immediately without a queue worker, so there are no queue counts, queued jobs, or worker completion records for them. `DispatchSync` is likewise not recorded, regardless of the configured driver.
- **Discard:** Jobs are discarded without running; there are no queue counts, queued jobs, or worker completion records for them.
- **Custom drivers:** Counts are available only if the driver implements the framework's queue sizing interface. Queued-job inspection and completed-job parameter capture are unsupported. Worker completion history and database-backed failures, retries, and batches depend on the driver's behavior and application configuration. Do not enable database or Redis inspection or capture for overridden connections.

History, failures, and batches require their respective database tables and configuration. Worker history and failed-attempt recording also require the package in every worker; failures are unavailable here if failed-job storage is disabled or managed externally. Batch-member links to queued jobs are limited as described below.

## Redis queues

With `QUEUE_CONNECTION=redis`, set `InspectRedis: true` to list and inspect jobs directly from the framework Redis driver's queue keys. Set `CaptureCompleted: true` and bind the dashboard in every worker to capture parameters when jobs are reserved, including jobs dispatched before capture was enabled. Failed jobs, retries, batches, and completed-job history use the application's database, so configure it and run the queue and dashboard migrations. Redis capture wraps the entire configured connection, including all its queues. Do not enable inspection or capture for a custom driver that overrides that connection. The Redis key layout is tied to the installed framework driver and should be rechecked when upgrading it.

Reserved job parameters are stored unencrypted in Redis under `queue-dashboard:capture:` keys and copied to the completed history database on success. Capture is best-effort: Redis errors, process crashes, or a job running longer than the capture retention can leave completed parameters unavailable. Keys expire after seven days by default, including for failed or released attempts; set `Options.RedisCaptureRetention` to a positive duration longer than your longest job if needed. Restrict access to Redis and the database and avoid placing secrets in job data. Pruning dashboard history does not remove these Redis keys; they expire independently.

To run the Redis integration tests, point `QUEUE_DASHBOARD_TEST_REDIS_URL` at a dedicated test Redis server and run `go test ./tests/feature -run TestQueueDashboardRedis`. Each test uses and clears its own uniquely named queue; an interrupted test can leave its keys behind. The tests skip when the variable is unset. Never point them at a production server.

## Batches

The Batches tab shows batches from the framework's configured batch database and tables, across queue connections, 10 per page. Open a batch to see progress, counts, and member statuses, also 10 per page. Links to job details depend on retained history and enabled queue inspection. Only the first 50 queued jobs per target are checked for batch links, so other queued members may show only their IDs. Older or external-driver jobs may also show only IDs. Batch progress follows the framework's successful-job count, so failed jobs do not advance the percentage. Cancellation prevents jobs not yet started from running; running jobs are not interrupted. Cancelled batches cannot be retried. To retry failures, dispatch batches with `AllowFailures()` and keep failed-job storage enabled. A retry may partially succeed before an error, so check the queue before retrying again. Concurrent retries from other processes are not serialized. Batch retention is managed using the framework's batch pruning facilities, independently of dashboard history.

## Failed-job attempts

The overview and failure details show the final worker attempt number, including releases and automatic retries. A manual retry starts a new sequence, so the count is for the current failure, not a lifetime total. Counts are recorded in the default database when a worker emits a failure event; install the package in every worker and run the package migrations. Existing failures, unreadable payloads, and failures recorded only by an external backend may show `Unavailable`. Recording is best-effort: a crash, database error, or retry racing the event can prevent capture. Failed attempt records remain after the framework deletes or retries a failure. To prune them explicitly, use `queue-dashboard:prune --failed-older-than=720h` (alongside any desired `--older-than` for completed records). Pruning these records does not delete failed jobs, but their attempt counts will become unavailable.

## Completed-job history

The package registers its own migrations and a worker event listener. Run `go run . migrate` and restart all dispatching processes and queue workers after installing or updating the package. Continue using the normal worker, including `go run . queue:work --concurrency=4`.

For a built-in database queue, set `CaptureCompleted: true` on a target and bind the same dashboard instance in `Options.Services` as above. The package wraps that entire connection (including all its queues) with the framework's database driver, storing job parameters in a hidden history row before pushing. A worker also captures jobs queued before capture was enabled. Successful completion makes the row visible. Redis capture works differently, as described above. Other drivers still record successful completions, but their parameters are unavailable. Do not enable capture for a connection overridden by another package or `Options.QueueConnections`; overrides may bypass the capture or change queue behavior. Apply the same configuration to every dispatcher and worker, with a shared default history database.

Each successful worker attempt is recorded on the application's default database, regardless of the queue driver or configured targets. The overview shows records across all connections; click one to see its job ID, name, connection, queue, attempt, duration, completion time and, when captured, parameters. Model-tagged fields contain the serialized model IDs, not a snapshot of the model after reloading. Synchronous jobs and `DispatchSync` do not emit worker events and are not recorded. Parameters for earlier completions cannot be recovered. Released, deleted, and failed jobs are not counted as completed.

History is best-effort: the framework emits the event after the job has been removed, and a process crash or database error can prevent a record from being saved. Recording errors are logged and do not change the job's outcome. Keep the package installed in every worker that should record history, and ensure all processes use the same database.

Parameters may include sensitive values and are stored unencrypted in the default database, including hidden staged records. Restrict database and dashboard access, avoid dispatching secrets as job data, and choose a suitable retention period. Records are retained indefinitely unless explicitly pruned. For example, `go run . queue-dashboard:prune --older-than=168h` permanently removes completed records older than seven days; it does not remove queued or failed jobs. Staged records can remain after failure, deletion, a cleared queue, or a failed push. To also remove old staged records, explicitly add `--staged-older-than=720h`. A still-queued or retried database job is captured again when reserved, but pruning a currently running job's staged record can lose its parameters. Choose the staged retention period accordingly.

Retry uses the framework's `Queue.Retry`: it pushes the job, then removes the failure. These steps are not atomic, so an error can mean the job was queued even if the failure remains. Check the queue before trying again. Duplicate submissions within one dashboard instance are serialized, but retries from other application instances or the CLI can race; coordinate operators and make jobs safe to repeat.