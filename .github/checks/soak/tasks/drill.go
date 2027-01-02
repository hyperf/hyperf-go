package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/hyperf/hf/queue"
	"github.com/redis/go-redis/v9"
)

// Exit only our child, after the real SETNX succeeded and before returning to
// HF. On takeover count the actual write outcomes through the same observer.
type commitHook struct {
	key                string
	crash              bool
	attempts, inserted atomic.Int32
}

func (*commitHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (*commitHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *commitHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if result, ok := cmd.(*redis.BoolCmd); ok && err == nil && (cmd.Name() == "setnx" || cmd.Name() == "set") && cmd.Args()[1] == h.key {
			h.attempts.Add(1)
			if result.Val() {
				h.inserted.Add(1)
				if h.crash {
					os.Exit(86)
				}
			}
		}
		return err
	}
}

func (p *probe) crash(ctx context.Context) error {
	owner, err := p.db.Get(ctx, p.prefix+"owner").Result()
	if err != nil || owner != strconv.Itoa(os.Getppid()) {
		return errors.New("not the drill child")
	}
	p.db.AddHook(&commitHook{key: p.prefix + "result|probe", crash: true})
	return p.jobs.Work(ctx)
}

func (p *probe) drill(ctx context.Context) (result error) {
	if err := p.claim(ctx); err != nil {
		return err
	}
	path, err := os.Executable()
	if err != nil {
		return err
	}
	stream := p.prefix + "stream"
	if err = p.db.XGroupCreateMkStream(ctx, stream, "slow", "0").Err(); err != nil {
		return err
	}
	if err = p.jobs.Publish(ctx, "probe", "tea"); err != nil {
		return err
	}
	start := time.Now()
	launch, stop := context.WithTimeout(ctx, 5*time.Second)
	child := exec.CommandContext(launch, path, "crash")
	child.Stderr = os.Stderr
	err = child.Run()
	stop()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 86 {
		return fmt.Errorf("missing post-write exit: %v", err)
	}
	first, err := p.read(ctx, "probe")
	if err != nil {
		return err
	}
	if first.State != "running" || first.Attempts != "1" || first.Value != "tea" || first.Generation != "0" {
		return fmt.Errorf("invalid crash point: %+v", first)
	}
	// Keep a second group pending until the first group has fully recovered.
	slow := func() (string, error) {
		batch, e := p.db.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "slow", Consumer: "observer", Streams: []string{stream, ">"}, Count: 1, Block: time.Second}).Result()
		if e != nil || len(batch) != 1 || len(batch[0].Messages) != 1 {
			return "", fmt.Errorf("slow group lost ticket: %v", e)
		}
		item := batch[0].Messages[0]
		raw, _ := item.Values["message"].(string)
		msg, e := queue.Decode([]byte(raw))
		if e != nil || msg.ID != "probe" || msg.Generation != 0 {
			return "", fmt.Errorf("unexpected ticket %s: %v", item.ID, e)
		}
		return item.ID, nil
	}
	original, err := slow()
	if err != nil {
		return err
	}
	pending, err := p.db.XPending(ctx, stream, "jobs").Result()
	if err != nil || pending.Count != 1 || pending.Lower != original {
		return fmt.Errorf("missing pending ticket: %v %v", pending, err)
	}

	hook := &commitHook{key: p.prefix + "result|probe"}
	p.db.AddHook(hook)
	work, cancel := context.WithTimeout(ctx, 40*time.Second)
	done := make(chan error, 1)
	go func() { done <- p.jobs.Work(work); cancel() }()
	enc := json.NewEncoder(os.Stdout)
	var ack int64
	defer func() {
		cancel()
		result = errors.Join(result, workerExit(<-done))
		if result == nil {
			result = enc.Encode(map[string]any{"at": time.Now().UTC(), "elapsed_ms": time.Since(start).Milliseconds(), "slow_ack": ack, "recovered": true})
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		row, err := p.read(work, "probe")
		if err != nil {
			return err
		}
		jobs, e := p.db.XPending(work, stream, "jobs").Result()
		if e != nil {
			return e
		}
		held, e := p.db.XPending(work, stream, "slow").Result()
		if e != nil {
			return e
		}
		length, e := p.db.XLen(work, stream).Result()
		if e != nil {
			return e
		}
		fields := map[string]any{"at": time.Now().UTC(), "elapsed_ms": time.Since(start).Milliseconds(), "exit": exit.ExitCode(), "xlen": length, "pending": jobs.Count, "slow_pending": held.Count, "retry_setnx": hook.attempts.Load(), "retry_inserted": hook.inserted.Load(), "record": row}
		if err = enc.Encode(fields); err != nil {
			return err
		}
		if held.Count != 1 || held.Lower != original || row.ResultEnd != first.ResultEnd || row.Value != "tea" || row.Generation != "0" || row.Body != first.Body || row.State == "dead" || hook.inserted.Load() != 0 {
			return errors.New("effect or ownership changed")
		}
		if row.State == "done" && jobs.Count == 0 {
			if row.Attempts != "2" || length != 2 || hook.attempts.Load() != 1 {
				return errors.New("unexpected redelivery or attempts")
			}
			break
		}
		select {
		case <-work.Done():
			return work.Err()
		case <-ticker.C:
		}
	}
	second, err := slow()
	if err != nil {
		return err
	}
	rangeRows, err := p.db.XRange(ctx, stream, "-", "+").Result()
	if err != nil || len(rangeRows) != 2 || rangeRows[0].ID != original || rangeRows[1].ID != second {
		return fmt.Errorf("slow group entries missing: %v", err)
	}
	ack, err = p.db.XAck(ctx, stream, "slow", original, second).Result()
	if err != nil || ack != 2 {
		return fmt.Errorf("slow ACK=%d err=%v", ack, err)
	}
	return nil
}
