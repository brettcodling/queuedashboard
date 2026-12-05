package queuedashboard

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
	"go.laravel.com/web"
)

type batchSummary struct{ queue.Batch }

func (b batchSummary) Label() string   { return cmp.Or(b.Name, "Unnamed batch") }
func (b batchSummary) Cancelled() bool { return b.Batch.Cancelled() }
func (b batchSummary) Finished() bool  { return b.Batch.Finished() }
func (b batchSummary) Progress() int   { return b.Batch.Progress() }

func (b batchSummary) Status() string {
	switch {
	case b.Cancelled():
		return "Cancelled"
	case b.Finished() && b.FailedJobs > 0:
		return "Finished with failures"
	case b.Finished():
		return "Completed"
	default:
		return "In progress"
	}
}

func (b batchSummary) StatusClass() string {
	switch {
	case b.Cancelled() || b.FailedJobs > 0:
		return "status-failed"
	case b.Finished():
		return "status-completed"
	default:
		return "status-running"
	}
}

type batchRow struct {
	ID          string
	Name        *string
	TotalJobs   int
	PendingJobs int
	FailedJobs  int
	CreatedAt   time.Time
	CancelledAt *time.Time
	FinishedAt  *time.Time
}

func (b batchRow) summary() batchSummary {
	var name string
	if b.Name != nil {
		name = *b.Name
	}
	return batchSummary{queue.Batch{ID: queue.BatchID(b.ID), Name: name, TotalJobs: b.TotalJobs,
		PendingJobs: b.PendingJobs, FailedJobs: b.FailedJobs, CreatedAt: b.CreatedAt,
		CancelledAt: b.CancelledAt, FinishedAt: b.FinishedAt}}
}

func batchStorage(ctx context.Context) (context.Context, string, string, bool, error) {
	settings := config.From(ctx).Queue.Batches
	if settings.Connection != "" {
		ctx = db.Connection(ctx, settings.Connection)
	}
	ctx = db.ReadFromWriter(ctx)
	table, jobsTable := cmp.Or(settings.Table, "job_batches"), cmp.Or(settings.JobsTable, "job_batch_jobs")
	for _, name := range []string{table, jobsTable} {
		exists, err := schema.HasTable(ctx, name)
		if err != nil || !exists {
			return ctx, table, jobsTable, false, err
		}
	}
	return ctx, table, jobsTable, true, nil
}

func recentBatches(ctx context.Context, page int) (bool, int, []batchSummary, error) {
	ctx, table, _, available, err := batchStorage(ctx)
	if err != nil || !available {
		return false, 0, nil, err
	}
	count, err := db.Table(table).Count(ctx)
	if err != nil {
		return false, 0, nil, err
	}
	rows, err := db.Table(table).Select("id", "name", "total_jobs", "pending_jobs", "failed_jobs", "created_at", "cancelled_at", "finished_at").
		OrderByDesc("created_at").OrderByDesc("id").Offset((page - 1) * listPageSize).Limit(listPageSize).Get[batchRow](ctx)
	if err != nil {
		return false, 0, nil, err
	}
	batches := make([]batchSummary, len(rows))
	for i, row := range rows {
		batches[i] = row.summary()
	}
	return true, count, batches, nil
}

type batchMember struct {
	JobID       string
	Status      string
	Name        string
	CompletedID int64
	Failed      bool
	Target      int
	Reference   string
}

type batchPage struct {
	Batch       batchSummary
	Members     []batchMember
	Page        int
	Previous    int
	Next        int
	CanRetry    bool
	ActionError string
}

func (d *Dashboard) batchView(r *web.Request, batch *queue.Batch, actionError string) *web.Response {
	var query struct {
		Page int `json:"page"`
	}
	if err := r.QueryInto(&query); err != nil {
		return web.Fail(err)
	}
	page := max(1, min(query.Page, 1000000))
	ctx, _, table, available, err := batchStorage(r)
	if err != nil {
		return web.Fail(err)
	}
	if !available {
		return web.Abort(http.StatusNotFound)
	}
	members, err := db.Table(table).Select("job_id", "status").Where("batch_id", "=", string(batch.ID)).
		OrderBy("job_id").Offset((page - 1) * listPageSize).Limit(listPageSize + 1).Get[batchMember](ctx)
	if err != nil {
		return web.Fail(err)
	}
	next := 0
	if len(members) > listPageSize {
		members = members[:listPageSize]
		if page < 1000000 {
			next = page + 1
		}
	}
	if err := d.decorateBatchMembers(r, members); err != nil {
		return web.Fail(err)
	}
	previous := 0
	if page > 1 {
		previous = page - 1
	}
	data := batchPage{Batch: batchSummary{*batch}, Members: members, Page: page, Previous: previous, Next: next,
		CanRetry: !batch.Cancelled() && batch.FailedJobs > 0 && queue.From(r).Failed() != nil, ActionError: actionError}
	return web.View("queue-dashboard::batch", data).WithHeader("Cache-Control", "no-store")
}

func (d *Dashboard) decorateBatchMembers(ctx context.Context, members []batchMember) error {
	if len(members) == 0 {
		return nil
	}
	ids := make([]string, len(members))
	byID := make(map[string]*batchMember, len(members))
	for i := range members {
		ids[i] = members[i].JobID
		byID[ids[i]] = &members[i]
	}
	historyCtx := db.ReadFromWriter(ctx)
	exists, err := schema.HasTable(historyCtx, completedTable)
	if err != nil {
		return err
	}
	if exists {
		rows, err := db.Table(completedTable).Select("id", "job_id", "name", "ready").WhereIn("job_id", ids).
			OrderByDesc("id").Get[struct {
			ID    int64
			JobID string
			Name  string
			Ready bool
		}](historyCtx)
		if err != nil {
			return err
		}
		for _, row := range rows {
			member := byID[row.JobID]
			if member.Name == "" && ((member.Status == "succeeded" && row.Ready) || (member.Status != "succeeded" && !row.Ready)) {
				member.Name = row.Name
				if member.Status == "succeeded" {
					member.CompletedID = row.ID
				}
			}
		}
	}
	queues := queue.From(ctx)
	if queues.Failed() != nil {
		settings := config.From(ctx).Queue.Failed
		failedCtx := ctx
		if settings.Connection != "" {
			failedCtx = db.Connection(failedCtx, settings.Connection)
		}
		rows, err := db.Table(cmp.Or(settings.Table, "failed_jobs")).Select("job_id", "payload").WhereIn("job_id", ids).
			Get[struct{ JobID, Payload string }](db.ReadFromWriter(failedCtx))
		if err != nil {
			return err
		}
		for _, row := range rows {
			member := byID[row.JobID]
			if member.Status == "failed" {
				member.Failed = true
				member.Name = cmp.Or((queue.FailedJob{Payload: []byte(row.Payload)}).Name(), member.Name)
			}
		}
	}
	for index, target := range d.targets() {
		connection := cmp.Or(target.Connection, queues.DefaultConnection())
		defaultQueue, ok := queues.QueueOf(connection)
		if !ok {
			continue
		}
		name := cmp.Or(target.Queue, defaultQueue)
		var jobs []queuedJob
		var err error
		switch config.From(ctx).Queue.Connections[connection].Driver {
		case "database":
			if !target.InspectDatabase {
				continue
			}
			jobs, _, err = d.listJobs(ctx, index, connection, name, 1, 50)
		case "redis":
			if !target.InspectRedis {
				continue
			}
			jobs, _, err = redisJobs(ctx, index, connection, name, 1, 50)
		default:
			continue
		}
		if err != nil {
			return err
		}
		for _, job := range jobs {
			if member := byID[job.ID]; member != nil && (member.Status == "pending" || member.Status == "failed") && !member.Failed {
				member.Name, member.Target, member.Reference = job.Name, job.Target, job.Reference
			}
		}
	}
	return nil
}

func (d *Dashboard) findBatch(r *web.Request) (*queue.Batch, bool, error) {
	_, _, _, available, err := batchStorage(r)
	if err != nil || !available {
		return nil, false, err
	}
	return queue.From(r).FindBatch(r, queue.BatchID(r.PathValue("batch")))
}

func (d *Dashboard) showBatch(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	batch, found, err := d.findBatch(r)
	if err != nil {
		return web.Fail(err)
	}
	if !found {
		return web.Abort(http.StatusNotFound)
	}
	return d.batchView(r, batch, "")
}

func (d *Dashboard) cancelBatch(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	batch, found, err := d.findBatch(r)
	if err != nil {
		return web.Fail(err)
	}
	if !found {
		return web.Abort(http.StatusNotFound)
	}
	if batch.Cancelled() || batch.Finished() {
		return d.batchView(r, batch, "This batch can no longer be cancelled.").WithStatus(http.StatusConflict)
	}
	if err := queue.From(r).CancelBatch(r, batch.ID); err != nil {
		return web.Fail(err)
	}
	return web.RedirectRoute("queue-dashboard.batch", "batch", batch.ID).With("queue-dashboard-status", "Batch cancellation requested.").WithHeader("Cache-Control", "no-store")
}

func (d *Dashboard) retryBatch(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	d.retryMu.Lock()
	defer d.retryMu.Unlock()
	batch, found, err := d.findBatch(r)
	if err != nil {
		return web.Fail(err)
	}
	if !found {
		return web.Abort(http.StatusNotFound)
	}
	if batch.Cancelled() || batch.FailedJobs == 0 || queue.From(r).Failed() == nil {
		return d.batchView(r, batch, "This batch cannot be retried.").WithStatus(http.StatusConflict)
	}
	count, err := queue.From(r).RetryBatch(r, batch.ID)
	if err != nil {
		return d.batchView(r, batch, "Retry could not be confirmed. Some jobs may already have been queued; check the queue before trying again.").WithStatus(http.StatusInternalServerError)
	}
	return web.RedirectRoute("queue-dashboard.batch", "batch", batch.ID).
		With("queue-dashboard-status", fmt.Sprintf("Sent %d failed jobs for retry.", count)).WithHeader("Cache-Control", "no-store")
}
