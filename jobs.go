package queuedashboard

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/web"
)

type jobRow struct {
	ID          int64
	Payload     string
	Attempts    int
	ReservedAt  *time.Time
	AvailableAt time.Time
	CreatedAt   time.Time
}

type queuedJob struct {
	Reference   string
	Target      int
	ID          string
	Name        string
	State       string
	Attempts    int
	Parameters  string
	AvailableAt time.Time
	CreatedAt   time.Time
}

func formatParameters(data []byte) string {
	var pretty bytes.Buffer
	if len(data) > 0 && json.Indent(&pretty, data, "", "  ") == nil {
		return pretty.String()
	}
	return "Unavailable (invalid or missing job data)"
}

func jobDetails(row jobRow, target int, now time.Time) queuedJob {
	var payload struct {
		ID   string          `json:"id"`
		Job  string          `json:"job"`
		Data json.RawMessage `json:"data"`
	}
	_ = json.Unmarshal([]byte(row.Payload), &payload)
	parameters := formatParameters(payload.Data)
	state := "Pending"
	if row.ReservedAt != nil && row.ReservedAt.After(now.Add(-queue.Lease)) {
		state = "Running"
	} else if row.ReservedAt == nil && row.AvailableAt.After(now) {
		state = "Delayed"
	}
	return queuedJob{
		Reference: fmt.Sprint(row.ID), Target: target, ID: cmp.Or(payload.ID, "Unknown"),
		Name: cmp.Or(payload.Job, "Unknown"), State: state, Attempts: row.Attempts,
		Parameters: parameters, AvailableAt: row.AvailableAt, CreatedAt: row.CreatedAt,
	}
}

func databaseJobs(ctx context.Context, connection, name string) (*db.Query, context.Context) {
	settings := config.From(ctx).Queue.Connections[connection]
	if settings.Connection != "" {
		ctx = db.Connection(ctx, settings.Connection)
	}
	ctx = db.ReadFromWriter(ctx)
	return db.Table(cmp.Or(settings.Table, "jobs")).Where("queue", "=", name), ctx
}

func (d *Dashboard) listJobs(ctx context.Context, target int, connection, name string, page, limit int) ([]queuedJob, bool, error) {
	query, ctx := databaseJobs(ctx, connection, name)
	rows, err := query.OrderByDesc("id").Offset((page - 1) * limit).Limit(limit + 1).Get[jobRow](ctx)
	if err != nil {
		return nil, false, err
	}
	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}
	jobs := make([]queuedJob, 0, len(rows))
	for _, row := range rows {
		jobs = append(jobs, jobDetails(row, target, date.Now(ctx)))
	}
	return jobs, more, nil
}

func (d *Dashboard) showJob(r *web.Request) *web.Response {
	if !d.authorized(r) {
		return web.Abort(http.StatusNotFound)
	}
	index, err := r.PathInt("target")
	if err != nil || index < 0 || index >= int64(len(d.targets())) {
		return web.Abort(http.StatusNotFound)
	}
	target := d.targets()[index]
	queues := queue.From(r)
	connection := cmp.Or(target.Connection, queues.DefaultConnection())
	defaultQueue, ok := queues.QueueOf(connection)
	if !ok {
		return web.Abort(http.StatusNotFound)
	}
	name := cmp.Or(target.Queue, defaultQueue)
	if target.InspectRedis && config.From(r).Queue.Connections[connection].Driver == "redis" {
		job, found, err := redisJob(r, int(index), connection, name, r.PathValue("job"))
		if err != nil {
			return web.Fail(fmt.Errorf("queue dashboard: find Redis job: %w", err))
		}
		if !found {
			return web.Abort(http.StatusNotFound)
		}
		return web.View("queue-dashboard::job", struct {
			Job               queuedJob
			Connection, Queue string
		}{job, connection, name}).WithHeader("Cache-Control", "no-store")
	}
	if !target.InspectDatabase || config.From(r).Queue.Connections[connection].Driver != "database" {
		return web.Abort(http.StatusNotFound)
	}
	id, err := r.PathInt("job")
	if err != nil || id < 1 {
		return web.Abort(http.StatusNotFound)
	}
	query, ctx := databaseJobs(r, connection, name)
	rows, err := query.Where("id", "=", id).Limit(1).Get[jobRow](ctx)
	if err != nil {
		return web.Fail(fmt.Errorf("queue dashboard: find queued job: %w", err))
	}
	if len(rows) == 0 {
		return web.Abort(http.StatusNotFound)
	}
	job := jobDetails(rows[0], int(index), date.Now(ctx))
	return web.View("queue-dashboard::job", struct {
		Job               queuedJob
		Connection, Queue string
	}{job, connection, name}).WithHeader("Cache-Control", "no-store")
}
