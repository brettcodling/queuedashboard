// Package queuedashboard provides a queue dashboard for Laravel for Go.
package queuedashboard

import (
	"cmp"
	"context"
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"strings"
	"sync"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

//go:embed views
var views embed.FS

const listPageSize = 10

type pagination struct {
	Page, Previous, Next int
}

func pageNavigation(page int, more bool) pagination {
	p := pagination{Page: page}
	if page > 1 {
		p.Previous = page - 1
	}
	if more && page < 1000000 {
		p.Next = page + 1
	}
	return p
}

// Target identifies a queue to monitor. Empty values use the default connection
// and that connection's default queue.
type Target struct {
	Connection string
	Queue      string
	// InspectDatabase enables job listing for a framework database driver.
	InspectDatabase bool
	// InspectRedis enables job listing for a framework Redis driver.
	InspectRedis bool
	// CaptureCompleted records parameters for database or Redis worker jobs.
	CaptureCompleted bool
}

// Options configures the dashboard. Access is denied unless Authorize is set
// and returns true. Targets defaults to the application's default queue.
type Options struct {
	Path      string
	Authorize func(*web.Request) bool
	Targets   []Target
	// RedisCaptureRetention limits how long reserved job parameters stay in Redis.
	// Zero defaults to seven days; a negative duration is invalid.
	RedisCaptureRetention time.Duration
}

// Dashboard installs the dashboard's routes and embedded view.
type Dashboard struct {
	options Options
	retryMu sync.Mutex
	app     *laravel.App
}

// New creates a dashboard package for laravel.Options.Packages.
func New(options Options) *Dashboard {
	options.Targets = append([]Target(nil), options.Targets...)
	if options.RedisCaptureRetention == 0 {
		options.RedisCaptureRetention = 7 * 24 * time.Hour
	}
	return &Dashboard{options: options}
}

// Bind connects queue capture to the initialized application.
// Call it from Options.Services before any jobs are dispatched or reserved.
func (d *Dashboard) Bind(app *laravel.App) { d.app = app }

// Register installs the dashboard into the host application.
func (d *Dashboard) Register(app *laravel.Registrar) error {
	if d.options.RedisCaptureRetention < 0 {
		return fmt.Errorf("queue dashboard: RedisCaptureRetention must be positive")
	}
	path := cmp.Or(d.options.Path, "/queue-dashboard")
	if !strings.HasPrefix(path, "/") || path == "/" || strings.ContainsAny(path, "{}?#*") || strings.HasSuffix(path, "/") {
		return fmt.Errorf("queue dashboard: Path must be an absolute, non-root route without parameters or a trailing slash")
	}
	files, err := fs.Sub(views, "views")
	if err != nil {
		return err
	}
	app.Views("queue-dashboard", files)
	app.Migrations(db.Migration{Name: "2026_12_05_000000_create_queue_dashboard_completed_jobs", Run: createCompletedJobs})
	app.Migrations(db.Migration{Name: "2026_12_05_000001_add_completed_job_parameters", Run: addCompletedParameters})
	app.Migrations(db.Migration{Name: "2026_12_05_000002_add_completed_job_ready", Run: addCompletedReady})
	app.Migrations(db.Migration{Name: "2026_12_05_000003_index_completed_job_id", Run: indexCompletedJobID})
	app.Migrations(db.Migration{Name: "2026_12_05_000004_create_failed_attempts", Run: createFailedAttempts})
	app.Listeners(laravel.ListenAtDispatch(d.recordCompletion))
	app.Listeners(laravel.ListenAtDispatch(d.recordFailedAttempt))
	app.Commands(&pruneCompleted{})
	registered := map[string]bool{}
	for _, target := range d.targets() {
		if !target.CaptureCompleted {
			continue
		}
		cfg := app.Config().Queue
		name := cmp.Or(target.Connection, cfg.Default)
		settings, ok := cfg.Connections[name]
		if !ok {
			return fmt.Errorf("queue dashboard: unknown queue connection %q", name)
		}
		if registered[name] {
			continue
		}
		var driver queue.Driver
		switch settings.Driver {
		case "database":
			driver = &captureDatabase{dashboard: d, connection: name, database: settings.Connection, table: cmp.Or(settings.Table, "jobs")}
		case "redis":
			driver = &captureRedis{dashboard: d, connection: name, redisConnection: cmp.Or(settings.Connection, "default"), blockFor: settings.BlockFor}
		default:
			continue
		}
		registered[name] = true
		app.QueueConnection(name, queue.Connection{Driver: driver, Queue: settings.Queue})
	}
	app.Web(func(route *routing.Router, _ *config.Config) {
		route.Get(path, d.show).Name("queue-dashboard.show")
		route.Get(path+"/jobs/{target}/{job}", d.showJob).Name("queue-dashboard.job")
		route.Get(path+"/completed/{job}", d.showCompletion).Name("queue-dashboard.completed")
		route.Get(path+"/failed/{job}", d.showFailure).Name("queue-dashboard.failure")
		route.Post(path+"/failed/{job}/retry", d.retryFailure).Name("queue-dashboard.retry")
		route.Get(path+"/batches/{batch}", d.showBatch).Name("queue-dashboard.batch")
		route.Post(path+"/batches/{batch}/cancel", d.cancelBatch).Name("queue-dashboard.batch.cancel")
		route.Post(path+"/batches/{batch}/retry", d.retryBatch).Name("queue-dashboard.batch.retry")
	})
	return nil
}

type queueStatus struct {
	Target     int
	Connection string
	Queue      string
	Available  bool
	Sizes      queue.Sizes
	Inspect    bool
	Jobs       []queuedJob
	Pages      pagination
}

type failedJob struct {
	ID         int64
	JobID      string
	Connection string
	Queue      string
	Payload    string
	Name       string
	FailedAt   time.Time
	Attempt    *int
}

type page struct {
	Tab              string
	Queues           []queueStatus
	FailedAvailable  bool
	FailedCount      int
	Failures         []failedJob
	HistoryAvailable bool
	CompletedCount   int
	Completed        []completedJob
	JobPages         pagination
	BatchesAvailable bool
	BatchCount       int
	Batches          []batchSummary
	BatchPage        int
	BatchPrevious    int
	BatchNext        int
}

func (d *Dashboard) show(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}

	var query struct {
		Tab          string `json:"tab"`
		Page         int    `json:"page"`
		QueuedPage   int    `json:"queued_page"`
		QueuedTarget int    `json:"queued_target"`
		BatchPage    int    `json:"batch_page"`
	}
	if err := r.QueryInto(&query); err != nil {
		return web.Fail(err)
	}
	data, err := d.snapshot(r, max(1, min(query.Page, 1000000)), max(1, min(query.QueuedPage, 1000000)), query.QueuedTarget, max(1, min(query.BatchPage, 1000000)), query.Tab)
	if err != nil {
		return web.Fail(err)
	}
	switch query.Tab {
	case "completed", "failed", "batches":
		data.Tab = query.Tab
	default:
		data.Tab = "queued"
	}
	return web.View("queue-dashboard::index", data).WithHeader("Cache-Control", "no-store")
}

func (d *Dashboard) authorized(r *web.Request) bool {
	return d.options.Authorize != nil && d.options.Authorize(r)
}

func (d *Dashboard) targets() []Target {
	if len(d.options.Targets) == 0 {
		return []Target{{}}
	}
	return d.options.Targets
}

func (d *Dashboard) snapshot(ctx context.Context, jobPage, queuedPage, queuedTarget, batchPage int, tab string) (page, error) {
	queues := queue.From(ctx)
	targets := d.targets()
	data := page{Queues: make([]queueStatus, 0, len(targets))}
	for index, target := range targets {
		connection := cmp.Or(target.Connection, queues.DefaultConnection())
		defaultQueue, ok := queues.QueueOf(connection)
		if !ok {
			return page{}, fmt.Errorf("queue dashboard: unknown connection %q", connection)
		}
		name := cmp.Or(target.Queue, defaultQueue)
		sizes, available, err := queues.Sizes(ctx, connection, name)
		if err != nil {
			return page{}, fmt.Errorf("queue dashboard: count %s/%s: %w", connection, name, err)
		}
		status := queueStatus{Target: index, Connection: connection, Queue: name, Available: available, Sizes: sizes}
		driver := config.From(ctx).Queue.Connections[connection].Driver
		if (target.InspectDatabase && driver == "database") || (target.InspectRedis && driver == "redis") {
			status.Inspect = true
			current := 1
			if index == queuedTarget {
				current = queuedPage
			}
			var more bool
			if driver == "redis" {
				status.Jobs, more, err = redisJobs(ctx, index, connection, name, current, listPageSize)
			} else {
				status.Jobs, more, err = d.listJobs(ctx, index, connection, name, current, listPageSize)
			}
			if err != nil {
				return page{}, fmt.Errorf("queue dashboard: list %s/%s: %w", connection, name, err)
			}
			status.Pages = pageNavigation(current, more)
		}
		data.Queues = append(data.Queues, status)
	}

	var err error
	completedPage := 1
	if tab == "completed" {
		completedPage = jobPage
	}
	data.HistoryAvailable, data.CompletedCount, data.Completed, err = completedHistory(ctx, completedPage)
	if err != nil {
		return page{}, fmt.Errorf("queue dashboard: list completed jobs: %w", err)
	}
	if tab == "completed" {
		data.JobPages = pageNavigation(completedPage, completedPage*listPageSize < data.CompletedCount)
	}
	data.BatchesAvailable, data.BatchCount, data.Batches, err = recentBatches(ctx, batchPage)
	if err != nil {
		return page{}, fmt.Errorf("queue dashboard: list batches: %w", err)
	}
	data.BatchPage = batchPage
	if batchPage > 1 {
		data.BatchPrevious = batchPage - 1
	}
	if batchPage*listPageSize < data.BatchCount && batchPage < 1000000 {
		data.BatchNext = batchPage + 1
	}
	if queues.Failed() == nil {
		return data, nil
	}
	historyCtx := db.ReadFromWriter(ctx)
	settings := config.From(ctx).Queue.Failed
	if settings.Connection != "" {
		ctx = db.Connection(ctx, settings.Connection)
	}
	ctx = db.ReadFromWriter(ctx)
	table := cmp.Or(settings.Table, "failed_jobs")
	count, err := db.Table(table).Count(ctx)
	if err != nil {
		return page{}, fmt.Errorf("queue dashboard: count failed jobs: %w", err)
	}
	failedPage := 1
	if tab == "failed" {
		failedPage = jobPage
	}
	failures, err := db.Table(table).Select("id", "job_id", "connection", "queue", "payload", "failed_at").OrderByDesc("id").Offset((failedPage - 1) * listPageSize).Limit(listPageSize).Get[failedJob](ctx)
	if err != nil {
		return page{}, fmt.Errorf("queue dashboard: list failed jobs: %w", err)
	}
	for i := range failures {
		failures[i].Name = cmp.Or((queue.FailedJob{Payload: []byte(failures[i].Payload)}).Name(), "Unknown")
		failures[i].Payload = ""
	}
	if err := loadFailureAttempts(historyCtx, failures); err != nil {
		return page{}, fmt.Errorf("queue dashboard: list failed attempts: %w", err)
	}
	data.FailedAvailable, data.FailedCount, data.Failures = true, count, failures
	if tab == "failed" {
		data.JobPages = pageNavigation(failedPage, failedPage*listPageSize < count)
	}
	return data, nil
}
