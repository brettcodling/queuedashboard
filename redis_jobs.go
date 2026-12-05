package queuedashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.laravel.com/date"
	"go.laravel.com/redis"
)

// The Redis queue driver's documented key layout keeps all keys in one cluster slot.
var redisListJobs = redis.NewScript(`
local skip, remaining = tonumber(ARGV[1]), tonumber(ARGV[2])
local result = {}
for i = 1, 3 do
  local count = i == 1 and redis.call('LLEN', KEYS[i]) or redis.call('ZCARD', KEYS[i])
  if skip >= count then
    skip = skip - count
  elseif remaining > 0 then
    local ids
    if i == 1 then ids = redis.call('LRANGE', KEYS[i], skip, skip + remaining - 1)
    else ids = redis.call('ZRANGE', KEYS[i], skip, skip + remaining - 1) end
    for _, id in ipairs(ids) do
      local payload = redis.call('HGET', KEYS[4], id)
      if payload then
        table.insert(result, {id, payload, redis.call('HGET', KEYS[5], id) or '0',
          redis.call('ZSCORE', KEYS[2], id) or '', redis.call('ZSCORE', KEYS[3], id) or ''})
      end
    end
    remaining = remaining - #ids
    skip = 0
  end
end
return result
`)

var redisFindJob = redis.NewScript(`
local id = ARGV[1]
local payload = redis.call('HGET', KEYS[4], id)
if not payload then return {} end
return {id, payload, redis.call('HGET', KEYS[5], id) or '0',
  redis.call('ZSCORE', KEYS[2], id) or '', redis.call('ZSCORE', KEYS[3], id) or ''}
`)

func redisQueueKeys(name string) []string {
	base := "queues:{" + name + "}"
	return []string{base, base + ":delayed", base + ":reserved", base + ":payloads", base + ":attempts"}
}

func redisJobData(values []any, target int, now time.Time) (queuedJob, error) {
	if len(values) != 5 {
		return queuedJob{}, fmt.Errorf("queue dashboard: invalid Redis job record")
	}
	fields := make([]string, 5)
	for i, value := range values {
		field, ok := value.(string)
		if !ok {
			return queuedJob{}, fmt.Errorf("queue dashboard: invalid Redis job field")
		}
		fields[i] = field
	}
	var payload struct {
		DispatchedAt int64 `json:"dispatched_at"`
	}
	_ = json.Unmarshal([]byte(fields[1]), &payload)
	created := time.Time{}
	if payload.DispatchedAt > 0 {
		created = time.Unix(payload.DispatchedAt, 0)
	}
	attempts, _ := strconv.Atoi(fields[2])
	row := jobRow{Payload: fields[1], Attempts: attempts, CreatedAt: created, AvailableAt: created}
	delayed, _ := strconv.ParseFloat(fields[3], 64)
	reserved, _ := strconv.ParseFloat(fields[4], 64)
	if delayed > 0 {
		row.AvailableAt = time.UnixMilli(int64(delayed))
	}
	if reserved > float64(now.UnixMilli()) {
		start := now
		row.ReservedAt = &start
	}
	job := jobDetails(row, target, now)
	job.Reference = fields[0]
	return job, nil
}

func redisJobs(ctx context.Context, target int, connection, name string, page, limit int) ([]queuedJob, bool, error) {
	client, err := redisClient(ctx, connection)
	if err != nil {
		return nil, false, err
	}
	rows, err := redisListJobs.Run(ctx, client, redisQueueKeys(name), (page-1)*limit, limit+1).Slice()
	if err != nil {
		return nil, false, err
	}
	more := len(rows) > limit
	if more {
		rows = rows[:limit]
	}
	jobs := make([]queuedJob, 0, len(rows))
	for _, row := range rows {
		values, ok := row.([]any)
		if !ok {
			return nil, false, fmt.Errorf("queue dashboard: invalid Redis job row")
		}
		job, err := redisJobData(values, target, date.Now(ctx))
		if err != nil {
			return nil, false, err
		}
		jobs = append(jobs, job)
	}
	return jobs, more, nil
}

func redisJob(ctx context.Context, target int, connection, name, id string) (queuedJob, bool, error) {
	if len(id) == 0 || len(id) > 128 || strings.Trim(id, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") != "" {
		return queuedJob{}, false, nil
	}
	client, err := redisClient(ctx, connection)
	if err != nil {
		return queuedJob{}, false, err
	}
	values, err := redisFindJob.Run(ctx, client, redisQueueKeys(name), id).Slice()
	if err != nil || len(values) == 0 {
		return queuedJob{}, false, err
	}
	job, err := redisJobData(values, target, date.Now(ctx))
	return job, err == nil, err
}
