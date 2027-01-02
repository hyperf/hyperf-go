package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/hyperf/hf/queue"
	"github.com/redis/go-redis/v9"
)

const (
	dayMS    = int64(24 * time.Hour / time.Millisecond)
	resultMS = 2 * dayMS
)

// Read Redis time, exact expiration instants and business values atomically.
// The script never writes. Expiration is always owned by the framework.
var observe = redis.NewScript(`
local t=redis.call('TIME')
local j=redis.call('HMGET',KEYS[1],'state','attempts','generation','body')
return {t[1]*1000+math.floor(t[2]/1000),
 redis.call('PEXPIRETIME',KEYS[1]),redis.call('PEXPIRETIME',KEYS[2]),
 j[1] or '', j[2] or '', j[3] or '', j[4] or '', redis.call('GET',KEYS[2]) or ''}`)

type observation struct {
	ID         string `json:"id"`
	Before     int64  `json:"before_ms"`
	Seen       int64  `json:"seen_ms"`
	JobEnd     int64  `json:"job_expire_ms"`
	ResultEnd  int64  `json:"result_expire_ms"`
	State      string `json:"state"`
	Attempts   string `json:"attempts"`
	Generation string `json:"generation"`
	Body       string `json:"body"`
	Value      string `json:"value"`
	Cache      string `json:"cached,omitempty"`
}

func (p *probe) read(ctx context.Context, id string) (observation, error) {
	keys := []string{p.prefix + "job|" + id, p.prefix + "result|" + id}
	a, err := observe.Run(ctx, p.db, keys).Slice()
	if err != nil {
		return observation{}, err
	}
	return observation{ID: id, Seen: a[0].(int64), JobEnd: a[1].(int64), ResultEnd: a[2].(int64), State: a[3].(string), Attempts: a[4].(string), Generation: a[5].(string), Body: a[6].(string), Value: a[7].(string)}, nil
}

func (row observation) verify(id, value string) error {
	m, err := queue.Decode([]byte(row.Body))
	var payload struct {
		Body string `json:"body"`
	}
	if err != nil || json.Unmarshal(m.Payload, &payload) != nil || m.Name != "hf.trace.v1.jobs" || m.ID != id || m.Generation != 0 || payload.Body != value || row.ID != id || row.State != "done" || row.Attempts != "1" || row.Generation != "0" || row.Value != value {
		return fmt.Errorf("task %s content or attempt mismatch: %+v", id, row)
	}
	jobWritten := row.JobEnd - dayMS
	resultWritten := row.ResultEnd - resultMS
	if row.Before <= 0 || jobWritten < row.Before || jobWritten > row.Seen ||
		(exclusive && (resultWritten < row.Before || resultWritten > jobWritten)) || (!exclusive && row.ResultEnd != -1) {
		return fmt.Errorf("task %s unexpected expiration: %+v", id, row)
	}
	return nil
}

func (p *probe) submit(ctx context.Context, id, value string) (observation, error) {
	ctx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	before, err := p.db.Time(ctx).Result()
	if err != nil {
		return observation{}, err
	}
	if err = p.jobs.Publish(ctx, id, value); err != nil {
		return observation{}, err
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return observation{}, ctx.Err()
		case <-ticker.C:
			row, e := p.read(ctx, id)
			if e != nil {
				return row, e
			}
			if row.State == "dead" {
				return row, fmt.Errorf("dead %s", id)
			}
			if row.State == "done" {
				row.Before = before.UnixMilli()
				return row, row.verify(id, value)
			}
		}
	}
}

func (row observation) compare(now observation) error {
	if now.Seen < row.Seen {
		return errors.New("Redis time reversed")
	}
	if row.JobEnd >= now.Seen {
		if row.JobEnd != now.JobEnd || row.State != now.State || row.Attempts != now.Attempts || row.Generation != now.Generation || row.Body != now.Body {
			return fmt.Errorf("job %s lost or changed", row.ID)
		}
	} else if now.JobEnd != -2 || now.State != "" {
		return fmt.Errorf("job %s did not expire", row.ID)
	}
	if row.ResultEnd == -1 || row.ResultEnd >= now.Seen {
		if now.Value != row.Value || row.ResultEnd != now.ResultEnd {
			return fmt.Errorf("result %s lost, changed or renewed", row.ID)
		}
	} else if now.ResultEnd != -2 || now.Value != "" {
		return fmt.Errorf("result %s did not expire", row.ID)
	}
	return nil
}

func (p *probe) check(ctx context.Context, n int, export bool) error {
	p.last.Store(strconv.Itoa(n))
	stats, err := p.metrics(ctx)
	if err != nil {
		return err
	}
	want := int64(n)
	length := want
	if exclusive {
		length = 0
	}
	if stats["pending"] != 0 || stats["lag"] != 0 || stats["dead"] != 0 || stats["due"] != 0 || stats["xlen"] != length || stats["entries_added"] != want || stats["audited"] != want {
		return fmt.Errorf("planned=%d stream or evidence mismatch %v", n, stats)
	}
	enc := json.NewEncoder(os.Stdout)
	for i := 1; i <= n; i++ {
		id := strconv.Itoa(i)
		raw, err := p.db.HGet(ctx, p.prefix+"audit", id).Bytes()
		if err != nil {
			return fmt.Errorf("task %s missing evidence: %w", id, err)
		}
		var row observation
		if err = json.Unmarshal(raw, &row); err != nil {
			return err
		}
		if err = row.verify(id, "tea-"+id); err != nil {
			return err
		}
		if row.Cache != row.Value {
			return fmt.Errorf("task %s cache mismatch", id)
		}
		now, err := p.read(ctx, id)
		if err != nil {
			return err
		}
		if err = row.compare(now); err != nil {
			return err
		}
		if export {
			if err = enc.Encode(row); err != nil {
				return err
			}
		}
	}
	// Reject unexpected effects even if a missing expected ID offsets the count.
	for _, kind := range []string{"job|", "result|"} {
		prefix := p.prefix + kind
		iter := p.db.Scan(ctx, 0, prefix+"*", 500).Iterator()
		for iter.Next(ctx) {
			id := strings.TrimPrefix(iter.Val(), prefix)
			i, e := strconv.Atoi(id)
			if e != nil || !valid(id) || i > n {
				return fmt.Errorf("unexpected key %s", iter.Val())
			}
		}
		if err := iter.Err(); err != nil {
			return err
		}
	}
	if export {
		return nil
	}
	stats["verified"] = want
	return enc.Encode(stats)
}
