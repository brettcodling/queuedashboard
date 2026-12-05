package queuedashboard

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/queue"
)

// captureDatabase delegates all queue operations to the framework's database
// driver. Reservations remain unwrapped so worker settlement is unchanged.
type captureDatabase struct {
	dashboard                   *Dashboard
	connection, database, table string
}

func (d *captureDatabase) driver() (*queue.DatabaseDriver, error) {
	if d.dashboard.app == nil {
		return nil, errors.New("queue dashboard: call Dashboard.Bind from Options.Services")
	}
	ctx := d.dashboard.app.Context(context.Background())
	if d.database != "" {
		ctx = db.Connection(ctx, d.database)
	}
	return queue.NewDatabaseDriver(db.From(ctx), d.table), nil
}

func (d *captureDatabase) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	driver, err := d.driver()
	if err != nil {
		return err
	}
	d.stage(ctx, name, payload)
	return driver.Push(ctx, name, payload, delay)
}

func (d *captureDatabase) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	driver, err := d.driver()
	if err != nil {
		return err
	}
	for _, payload := range payloads {
		d.stage(ctx, name, payload)
	}
	return driver.PushBulk(ctx, name, payloads)
}

func (d *captureDatabase) Reserve(ctx context.Context, names []string) (queue.Reserved, error) {
	driver, err := d.driver()
	if err != nil {
		return nil, err
	}
	job, err := driver.Reserve(ctx, names)
	if err == nil && job != nil {
		// Jobs queued before capture was enabled can still be recorded here.
		d.stage(ctx, job.Queue(), job.Payload())
	}
	return job, err
}

func (d *captureDatabase) Clear(ctx context.Context, name string) (int64, error) {
	driver, err := d.driver()
	if err != nil {
		return 0, err
	}
	return driver.Clear(ctx, name)
}

func (d *captureDatabase) Sizes(ctx context.Context, name string) (queue.Sizes, error) {
	driver, err := d.driver()
	if err != nil {
		return queue.Sizes{}, err
	}
	return driver.Sizes(ctx, name)
}

func (d *captureDatabase) stage(ctx context.Context, name string, raw []byte) {
	var payload struct {
		ID   string          `json:"id"`
		Job  string          `json:"job"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &payload) != nil || payload.ID == "" || payload.Job == "" || len(payload.Data) == 0 {
		return
	}
	ctx = db.Outside(ctx)
	history := db.From(d.dashboard.app.Context(context.Background())).Within(ctx)
	_, err := db.Table(completedTable).On(history).InsertOrIgnore(ctx, db.Values{
		"job_id": payload.ID, "name": payload.Job, "connection": d.connection, "queue": name,
		"attempt": 0, "duration_nanos": 0, "completed_at": date.Now(ctx),
		"parameters": string(payload.Data), "ready": false, "capture_key": captureKey(d.connection, name, payload.ID),
	})
	if err != nil {
		slog.ErrorContext(ctx, "queue dashboard: unable to capture job parameters", "error", err)
	}
}

func captureKey(connection, name, id string) string {
	data, _ := json.Marshal([]string{connection, name, id})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
