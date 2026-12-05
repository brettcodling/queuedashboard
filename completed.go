package queuedashboard

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"go.laravel.com/console"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
	"go.laravel.com/web"
)

const completedTable = "queue_dashboard_completed_jobs"

type completedJob struct {
	ID            int64
	JobID         string
	Name          string
	Connection    string
	Queue         string
	Attempt       int
	DurationNanos int64
	CompletedAt   time.Time
	Parameters    *string
}

func (j completedJob) Duration() string { return time.Duration(j.DurationNanos).String() }

func (j completedJob) DisplayParameters() string {
	if j.Parameters == nil {
		return "Unavailable: parameters were not recorded for this job."
	}
	return formatParameters([]byte(*j.Parameters))
}

func createCompletedJobs(ctx context.Context) error {
	return schema.Create(ctx, completedTable, func(table *schema.Blueprint) {
		table.ID()
		table.String("job_id")
		table.LongText("name")
		table.String("connection")
		table.String("queue")
		table.Integer("attempt")
		table.BigInteger("duration_nanos")
		table.Timestamp("completed_at")
		table.Index("completed_at")
	})
}

func addCompletedParameters(ctx context.Context) error {
	return schema.Alter(ctx, completedTable, func(table *schema.Blueprint) {
		table.LongText("parameters").Nullable()
	})
}

func addCompletedReady(ctx context.Context) error {
	return schema.Alter(ctx, completedTable, func(table *schema.Blueprint) {
		table.Boolean("ready").Default(true)
	})
}

func indexCompletedJobID(ctx context.Context) error {
	return schema.Alter(ctx, completedTable, func(table *schema.Blueprint) {
		table.String("capture_key").Nullable().Unique()
	})
}

func (d *Dashboard) recordCompletion(ctx context.Context, event queue.JobProcessed) error {
	if event.Outcome != queue.Succeeded {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	values := db.Values{"attempt": event.Job.Attempt, "duration_nanos": int64(event.Duration), "completed_at": date.Now(ctx), "ready": true, "capture_key": nil}
	updated, err := db.Table(completedTable).Where("capture_key", "=", captureKey(event.Job.Connection, event.Job.Queue, string(event.Job.ID))).
		Where("name", "=", event.Job.Name).Where("ready", "=", false).Update(ctx, values)
	if err == nil && updated == 0 {
		values["job_id"] = string(event.Job.ID)
		values["name"] = event.Job.Name
		values["connection"] = event.Job.Connection
		values["queue"] = event.Job.Queue
		parameters, captureErr := d.redisParameters(ctx, event.Job)
		if captureErr != nil {
			slog.ErrorContext(ctx, "queue dashboard: unable to read Redis job parameters", "error", captureErr)
		} else if parameters != nil {
			values["parameters"] = *parameters
		}
		err = db.Table(completedTable).Insert(ctx, values)
	}
	if err != nil {
		slog.ErrorContext(ctx, "queue dashboard: unable to record completed job", "error", err)
	}
	return nil
}

func completedHistory(ctx context.Context, page int) (bool, int, []completedJob, error) {
	ctx = db.ReadFromWriter(ctx)
	exists, err := schema.HasTable(ctx, completedTable)
	if err != nil || !exists {
		return false, 0, nil, err
	}
	query := db.Table(completedTable).Where("ready", "=", true)
	count, err := query.Count(ctx)
	if err != nil {
		return false, 0, nil, err
	}
	jobs, err := query.Select("id", "job_id", "name", "connection", "queue", "attempt", "duration_nanos", "completed_at").OrderByDesc("completed_at").OrderByDesc("id").Offset((page - 1) * listPageSize).Limit(listPageSize).Get[completedJob](ctx)
	return true, count, jobs, err
}

func (d *Dashboard) showCompletion(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	id, err := r.PathInt("job")
	if err != nil || id < 1 {
		return web.Abort(http.StatusNotFound)
	}
	ctx := db.ReadFromWriter(r)
	exists, err := schema.HasTable(ctx, completedTable)
	if err != nil {
		return web.Fail(err)
	}
	if !exists {
		return web.Abort(http.StatusNotFound)
	}
	rows, err := db.Table(completedTable).Where("ready", "=", true).Where("id", "=", id).Limit(1).Get[completedJob](ctx)
	if err != nil {
		return web.Fail(err)
	}
	if len(rows) == 0 {
		return web.Abort(http.StatusNotFound)
	}
	return web.View("queue-dashboard::completed", rows[0]).WithHeader("Cache-Control", "no-store")
}

type pruneCompleted struct {
	olderThan       time.Duration
	stagedOlderThan time.Duration
	failedOlderThan time.Duration
}

func (*pruneCompleted) Name() string        { return "queue-dashboard:prune" }
func (*pruneCompleted) Description() string { return "Remove old queue dashboard history" }
func (p *pruneCompleted) Flags(flags *flag.FlagSet) {
	flags.DurationVar(&p.olderThan, "older-than", 7*24*time.Hour, "Remove history older than this duration")
	flags.DurationVar(&p.stagedOlderThan, "staged-older-than", 0, "Also remove staged records older than this duration")
	flags.DurationVar(&p.failedOlderThan, "failed-older-than", 0, "Also remove failed attempt counts older than this duration")
}

func (p *pruneCompleted) Run(ctx context.Context, c *console.Console) error {
	if p.olderThan <= 0 || p.stagedOlderThan < 0 || p.failedOlderThan < 0 {
		return errors.New("queue dashboard: older-than must be positive and optional retention durations cannot be negative")
	}
	deleted, err := db.Table(completedTable).Where("ready", "=", true).Where("completed_at", "<", date.Now(ctx).Add(-p.olderThan)).Delete(ctx)
	if err != nil {
		return fmt.Errorf("queue dashboard: prune history: %w", err)
	}
	c.Linef("Removed %d completed job records.", deleted)
	if p.stagedOlderThan > 0 {
		staged, err := db.Table(completedTable).Where("ready", "=", false).Where("completed_at", "<", date.Now(ctx).Add(-p.stagedOlderThan)).Delete(ctx)
		if err != nil {
			return fmt.Errorf("queue dashboard: prune staged history: %w", err)
		}
		c.Linef("Removed %d staged job records.", staged)
	}
	if p.failedOlderThan > 0 {
		failed, err := db.Table(failedAttemptsTable).Where("recorded_at", "<", date.Now(ctx).Add(-p.failedOlderThan)).Delete(ctx)
		if err != nil {
			return fmt.Errorf("queue dashboard: prune failed attempt counts: %w", err)
		}
		c.Linef("Removed %d failed attempt records.", failed)
	}
	return nil
}
