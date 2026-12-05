package queuedashboard

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/queue/redisqueue"
	"go.laravel.com/redis"
)

type captureRedis struct {
	dashboard                   *Dashboard
	connection, redisConnection string
	blockFor                    time.Duration
}

func (d *captureRedis) driver() (*redisqueue.Driver, redis.Client, error) {
	if d.dashboard.app == nil {
		return nil, nil, errors.New("queue dashboard: call Dashboard.Bind from Options.Services")
	}
	ctx := d.dashboard.app.Context(context.Background())
	client, err := redis.Manager(ctx).Client(d.redisConnection)
	if err != nil {
		return nil, nil, err
	}
	return redisqueue.New(client, d.blockFor), client, nil
}

func (d *captureRedis) Push(ctx context.Context, name string, payload []byte, delay time.Duration) error {
	driver, _, err := d.driver()
	if err != nil {
		return err
	}
	return driver.Push(ctx, name, payload, delay)
}

func (d *captureRedis) PushBulk(ctx context.Context, name string, payloads [][]byte) error {
	driver, _, err := d.driver()
	if err != nil {
		return err
	}
	return driver.PushBulk(ctx, name, payloads)
}

func (d *captureRedis) Reserve(ctx context.Context, names []string) (queue.Reserved, error) {
	driver, client, err := d.driver()
	if err != nil {
		return nil, err
	}
	job, err := driver.Reserve(ctx, names)
	if err != nil || job == nil {
		return job, err
	}
	var payload struct {
		ID   string          `json:"id"`
		Job  string          `json:"job"`
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(job.Payload(), &payload) == nil && payload.ID != "" && payload.Job != "" && len(payload.Data) > 0 {
		key := redisCaptureKey(d.connection, job.Queue(), payload.ID, payload.Job, job.Attempts())
		if err := client.Set(ctx, key, []byte(payload.Data), d.dashboard.options.RedisCaptureRetention).Err(); err != nil {
			slog.ErrorContext(ctx, "queue dashboard: unable to capture Redis job parameters", "error", err)
		}
	}
	return job, nil
}

func (d *captureRedis) Clear(ctx context.Context, name string) (int64, error) {
	driver, _, err := d.driver()
	if err != nil {
		return 0, err
	}
	return driver.Clear(ctx, name)
}

func (d *captureRedis) Sizes(ctx context.Context, name string) (queue.Sizes, error) {
	driver, _, err := d.driver()
	if err != nil {
		return queue.Sizes{}, err
	}
	return driver.Sizes(ctx, name)
}

func redisCaptureKey(connection, name, id, job string, attempt int) string {
	return "queue-dashboard:capture:{" + name + "}:" + captureKey(connection, name, fmt.Sprintf("%s:%s:%d", id, job, attempt))
}

func redisClient(ctx context.Context, connection string) (redis.Client, error) {
	settings := config.From(ctx).Queue.Connections[connection]
	return redis.Manager(ctx).Client(cmp.Or(settings.Connection, "default"))
}

func (d *Dashboard) redisParameters(ctx context.Context, info queue.JobInfo) (*string, error) {
	if config.From(ctx).Queue.Connections[info.Connection].Driver != "redis" {
		return nil, nil
	}
	enabled := false
	for _, target := range d.targets() {
		if target.CaptureCompleted && cmp.Or(target.Connection, queue.From(ctx).DefaultConnection()) == info.Connection {
			enabled = true
			break
		}
	}
	if !enabled {
		return nil, nil
	}
	client, err := redisClient(ctx, info.Connection)
	if err != nil {
		return nil, err
	}
	value, err := client.Get(ctx, redisCaptureKey(info.Connection, info.Queue, string(info.ID), info.Name, info.Attempt)).Result()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &value, nil
}
