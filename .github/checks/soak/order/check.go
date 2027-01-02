package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
)

// The oracle reads raw SQL and Redis records from a separate process. Derive
// expectations from the external launch plan, never from observed orders.
type record struct {
	ID, Tenant, Balance, Version, Enabled                              int64
	LedgerTenant, Amount, NoticeTenant, NoticeAmount, NoticeGeneration int64
	Job, Envelope, State                                               string
	Generation, Sends, FailedAttempts, AttemptGeneration               int64
}

func expected(id int64) record {
	amount := 1 + id%97
	jobID := strconv.FormatInt(id, 10)
	raw := fmt.Sprintf(`{"id":"%d","name":"refund.notify","payload":{"Order":%d,"Tenant":7,"Amount":%d}}`, id, id, amount)
	return record{ID: id, Tenant: 7, Balance: 100 - amount, Version: 2, LedgerTenant: 7, Amount: amount, NoticeTenant: 7, NoticeAmount: amount, Job: jobID, Envelope: raw, State: "done", Sends: 1}
}

var (
	errMissing   = errors.New("missing order")
	errDuplicate = errors.New("duplicate business effect")
	errMismatch  = errors.New("unexpected fields")
)

type reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func checkRows(ctx context.Context, source reader, first, last int64, out *json.Encoder) error {
	// Non-unique ledger, notice and attempt indexes expose duplicate writes as
	// extra rows. No DISTINCT or aggregate can collapse them.
	rows, err := source.QueryContext(ctx, `
 SELECT o.id,o.tenant,o.balance,o.version,o.enabled,
        l.tenant,l.amount,n.tenant,n.amount,n.generation,
        j.job_id,j.envelope,j.state,j.generation,j.sends,j.failed_attempts,a.generation
 FROM orders o
 LEFT JOIN ledger l ON l.id=o.id
 LEFT JOIN notices n ON n.id=o.id
 LEFT JOIN hf_jobs j ON j.job_id=CAST(o.id AS BINARY)
 LEFT JOIN attempts a ON a.job_id=j.job_id
 WHERE o.id BETWEEN ? AND ? ORDER BY o.id`, first, last)
	if err != nil {
		return err
	}
	defer rows.Close()
	id := first
	for rows.Next() {
		var r record
		if err := rows.Scan(&r.ID, &r.Tenant, &r.Balance, &r.Version, &r.Enabled, &r.LedgerTenant, &r.Amount, &r.NoticeTenant, &r.NoticeAmount, &r.NoticeGeneration, &r.Job, &r.Envelope, &r.State, &r.Generation, &r.Sends, &r.FailedAttempts, &r.AttemptGeneration); err != nil {
			return fmt.Errorf("missing order component at id=%d: %w", id, err)
		}
		if r.ID < id {
			return fmt.Errorf("%w at id=%d", errDuplicate, r.ID)
		}
		if r.ID > id {
			return fmt.Errorf("%w at id=%d", errMissing, id)
		}
		if r != expected(id) || id > last {
			return fmt.Errorf("%w at id=%d actual=%+v", errMismatch, id, r)
		}
		if err := out.Encode(r); err != nil {
			return err
		}
		id++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if id != last+1 {
		return fmt.Errorf("%w from id=%d to %d", errMissing, id, last)
	}
	return nil
}

func (b *bench) checkStream(ctx context.Context, n int64, out *json.Encoder) error {
	length, err := b.peer.XLen(ctx, b.stream).Result()
	if err != nil || length != n {
		return fmt.Errorf("stream length=%d want=%d err=%v", length, n, err)
	}
	groups, err := b.peer.XInfoGroups(ctx, b.stream).Result()
	if err != nil || len(groups) != 1 || groups[0].Name != group || groups[0].Lag != 0 || groups[0].EntriesRead != n || groups[0].Pending != 0 {
		return fmt.Errorf("incomplete consumption: %+v err=%v", groups, err)
	}
	pending, err := b.peer.XPending(ctx, b.stream, group).Result()
	if err != nil || pending.Count != 0 {
		return fmt.Errorf("outstanding ACKs: %+v err=%v", pending, err)
	}
	seen := make([]bool, n+1)
	start, last := "-", ""
	var count int64
	for count < n {
		batch, err := b.peer.XRangeN(ctx, b.stream, start, "+", 1024).Result()
		if err != nil || len(batch) == 0 {
			return fmt.Errorf("incomplete stream after %q: %v", start, err)
		}
		for _, item := range batch {
			raw, ok := item.Values["message"].(string)
			var envelope struct {
				ID string `json:"id"`
			}
			if !ok || len(item.Values) != 1 || json.Unmarshal([]byte(raw), &envelope) != nil {
				return fmt.Errorf("invalid stream entry %s", item.ID)
			}
			id, err := strconv.ParseInt(envelope.ID, 10, 64)
			if err != nil || id < 1 || id > n || seen[id] || raw != expected(id).Envelope {
				return fmt.Errorf("unexpected stream entry %s job=%q", item.ID, envelope.ID)
			}
			seen[id] = true
			last = item.ID
			count++
			if err := out.Encode(map[string]any{"ticket": item.ID, "message": json.RawMessage(raw)}); err != nil {
				return err
			}
		}
		start = "(" + last
	}
	if last != groups[0].LastDeliveredID {
		return fmt.Errorf("stream tail %s not delivered: %+v", last, groups)
	}
	return out.Encode(groups[0])
}

func (b *bench) check(ctx context.Context, args []string, evidence bool) error {
	if len(args) != 1 && len(args) != 2 {
		return errors.New("expected N or FIRST LAST")
	}
	first, last := int64(1), int64(0)
	var err error
	if len(args) == 2 {
		first, err = strconv.ParseInt(args[0], 10, 64)
		if err != nil {
			return err
		}
	}
	last, err = strconv.ParseInt(args[len(args)-1], 10, 64)
	if err != nil || first < 1 || last < first {
		return errors.New("invalid range")
	}
	var dst io.Writer = io.Discard
	if evidence {
		dst = os.Stdout
	}
	out := json.NewEncoder(dst)
	if err := checkRows(ctx, b.db, first, last, out); err != nil {
		return err
	}
	summary := map[string]any{"first": first, "last": last, "orders": last - first + 1, "differences": 0}
	if len(args) == 1 {
		for _, table := range []string{"orders", "ledger", "notices", "hf_jobs", "attempts"} {
			var count int64
			if err := b.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
				return err
			}
			if count != last {
				return fmt.Errorf("unexpected %s count=%d expected=%d", table, count, last)
			}
			summary[table] = count
		}
		if err := b.checkStream(ctx, last, out); err != nil {
			return err
		}
		summary["acked"] = last
		summary["pending"] = 0
	}
	return json.NewEncoder(os.Stdout).Encode(summary)
}
