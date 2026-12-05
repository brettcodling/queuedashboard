package queuedashboard

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
	"go.laravel.com/web"
)

const failedAttemptsTable = "queue_dashboard_failed_attempts"

type failurePage struct {
	Job        queue.FailedJob
	Details    queuedJob
	RetryError string
	Attempt    *int
}

func createFailedAttempts(ctx context.Context) error {
	return schema.Create(ctx, failedAttemptsTable, func(table *schema.Blueprint) {
		table.ID()
		table.String("job_id").Length(36)
		table.BigInteger("failure_id")
		table.Integer("attempt")
		table.Timestamp("recorded_at")
		table.Unique("job_id", "failure_id")
		table.Index("recorded_at")
	})
}

type failureRecord struct {
	ID         int64
	Connection string
	Queue      string
	Payload    string
	FailedAt   time.Time
}

func findFailureRecord(ctx context.Context, id queue.JobID) (failureRecord, bool, error) {
	settings := config.From(ctx).Queue.Failed
	if settings.Connection != "" {
		ctx = db.Connection(ctx, settings.Connection)
	}
	rows, err := db.Table(cmp.Or(settings.Table, "failed_jobs")).Where("job_id", "=", string(id)).Limit(1).Get[failureRecord](db.ReadFromWriter(ctx))
	if err != nil || len(rows) == 0 {
		return failureRecord{}, false, err
	}
	return rows[0], true, nil
}

func (d *Dashboard) recordFailedAttempt(ctx context.Context, event queue.JobFailed) error {
	ctx = context.WithoutCancel(ctx)
	if queue.From(ctx).Failed() == nil || event.Job.Attempt < 1 {
		return nil
	}
	record, found, err := findFailureRecord(ctx, event.Job.ID)
	if err == nil && found && record.Connection == event.Job.Connection && record.Queue == event.Job.Queue &&
		(queue.FailedJob{Payload: []byte(record.Payload)}).Name() == event.Job.Name {
		_, err = db.Table(failedAttemptsTable).InsertOrIgnore(ctx, db.Values{
			"job_id": string(event.Job.ID), "failure_id": record.ID, "attempt": event.Job.Attempt, "recorded_at": date.Now(ctx),
		})
	}
	if err != nil {
		slog.ErrorContext(ctx, "queue dashboard: unable to record failed job attempt", "error", err)
	}
	return nil
}

func failureAttempt(ctx context.Context, job queue.FailedJob) (*int, error) {
	ctx = db.ReadFromWriter(ctx)
	exists, err := schema.HasTable(ctx, failedAttemptsTable)
	if err != nil || !exists {
		return nil, err
	}
	record, found, err := findFailureRecord(ctx, job.ID)
	if err != nil || !found || record.Connection != job.Connection || record.Queue != job.Queue || !record.FailedAt.Equal(job.FailedAt) {
		return nil, err
	}
	rows, err := db.Table(failedAttemptsTable).Where("job_id", "=", string(job.ID)).Where("failure_id", "=", record.ID).
		Limit(1).Get[struct{ Attempt int }](ctx)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0].Attempt, nil
}

func loadFailureAttempts(ctx context.Context, failures []failedJob) error {
	if len(failures) == 0 {
		return nil
	}
	exists, err := schema.HasTable(ctx, failedAttemptsTable)
	if err != nil || !exists {
		return err
	}
	ids := make([]int64, len(failures))
	jobIDs := make([]string, len(failures))
	for i, failure := range failures {
		ids[i], jobIDs[i] = failure.ID, failure.JobID
	}
	rows, err := db.Table(failedAttemptsTable).WhereIn("failure_id", ids).WhereIn("job_id", jobIDs).
		Get[struct {
		JobID     string
		FailureID int64
		Attempt   int
	}](ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		for i := range failures {
			if failures[i].ID == row.FailureID && failures[i].JobID == row.JobID {
				attempt := row.Attempt
				failures[i].Attempt = &attempt
				break
			}
		}
	}
	return nil
}

func (d *Dashboard) findFailure(r *web.Request) (queue.FailedJob, bool, error) {
	store := queue.From(r).Failed()
	if store == nil {
		return queue.FailedJob{}, false, nil
	}
	return store.Find(r, queue.JobID(r.PathValue("job")))
}

func failureView(ctx context.Context, job queue.FailedJob, retryError string) *web.Response {
	attempt, err := failureAttempt(ctx, job)
	if err != nil {
		return web.Fail(err)
	}
	data := failurePage{Job: job, Details: jobDetails(jobRow{Payload: string(job.Payload)}, 0, job.FailedAt), RetryError: retryError, Attempt: attempt}
	return web.View("queue-dashboard::failure", data).WithHeader("Cache-Control", "no-store")
}

func (d *Dashboard) showFailure(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	job, ok, err := d.findFailure(r)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Abort(http.StatusNotFound)
	}
	return failureView(r, job, "")
}

func (d *Dashboard) retryFailure(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	job, ok, err := d.findFailure(r)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Abort(http.StatusNotFound)
	}
	if err := queue.From(r).Retry(r, job); err != nil {
		return failureView(r, job, "Retry could not be confirmed. The job may already have been queued; check the queue before trying again.").WithStatus(http.StatusInternalServerError)
	}
	return web.RedirectRoute("queue-dashboard.show").With("queue-dashboard-status", "Job sent for retry.").WithHeader("Cache-Control", "no-store")
}
