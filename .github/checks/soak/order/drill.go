package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/hyperf/hf/data"
	"github.com/hyperf/hf/queue"
	"github.com/hyperf/hf/queue/outbox"
	"github.com/redis/go-redis/v9"
)

// Force InnoDB to select the lightweight HF transaction, then deliberately
// ignore 1213 and try to continue. Even a late Outbox insert must fail.
func (b *bench) deadlock(ctx context.Context, id int64) error {
	hooks := 0
	blocked := false
	outcome := data.Within(ctx, b.db, func(tx *data.Scope) error {
		tx.AfterCommit(func(context.Context) error { hooks++; return nil })
		if _, err := tx.ExecContext(ctx, "UPDATE locks SET n=n+1 WHERE k=1"); err != nil {
			return err
		}
		peer, err := b.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer peer.Rollback()
		if _, err = peer.ExecContext(ctx, "UPDATE locks SET n=n+1 WHERE k BETWEEN 2 AND 8"); err != nil {
			return err
		}
		joined := make(chan error, 1)
		go func() { _, err := peer.ExecContext(ctx, "UPDATE locks SET n=n+1 WHERE k=1"); joined <- err }()
		_, err = tx.ExecContext(ctx, "UPDATE locks SET n=n+1 WHERE k=2")
		if e := <-joined; e != nil {
			return e
		}
		if !errors.Is(err, &mysql.MySQLError{Number: 1213}) {
			return fmt.Errorf("expected deadlock: %v", err)
		}
		msg, err := queue.NewMessage("late", job, id)
		if err != nil {
			return err
		}
		blocked = errors.Is(transact(ctx, tx, id), sql.ErrTxDone) && errors.Is(outbox.Enqueue(ctx, tx, msg), sql.ErrTxDone)
		return nil
	})
	var n int64
	err := b.db.QueryRowContext(ctx, `
 SELECT (SELECT SUM(n) FROM locks)
  +(SELECT COUNT(*) FROM orders WHERE id=?)
  +(SELECT COUNT(*) FROM ledger WHERE id=?)
  +(SELECT COUNT(*) FROM hf_jobs WHERE job_id IN (?, 'late'))`, id, id, strconv.FormatInt(id, 10)).Scan(&n)
	if err != nil || n != 0 || !blocked || hooks != 0 || outcome.State != data.RolledBack || !errors.Is(outcome.Err, &mysql.MySQLError{Number: 1213}) {
		return fmt.Errorf("deadlock did not roll back: outcome=%+v hooks=%d blocked=%t residue=%d err=%v", outcome, hooks, blocked, n, err)
	}
	return nil
}

// Drop only the successful COMMIT response on the dedicated writer socket.
// The driver must not see the OK packet or replay the transaction.
type dropReply struct {
	net.Conn
	armed, lost *atomic.Bool
}

func (c dropReply) Read(p []byte) (int, error) {
	if !c.armed.Swap(false) {
		return c.Conn.Read(p)
	}
	defer c.Close()
	var packet [5]byte
	if _, err := io.ReadFull(c.Conn, packet[:]); err != nil {
		return 0, err
	}
	c.lost.Store(packet[3] == 1 && packet[4] == 0)
	return 0, io.EOF
}

func (b *bench) uncertain(ctx context.Context, id int64) error {
	cfg := b.config.Clone()
	var armed, lost atomic.Bool
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := new(net.Dialer).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return dropReply{c, &armed, &lost}, nil
	}
	db, err := openDB(cfg)
	if err != nil {
		return err
	}
	defer db.Close()
	calls, hooks := 0, 0
	result := data.Within(ctx, db, func(tx *data.Scope) error {
		calls++
		tx.AfterCommit(func(context.Context) error { hooks++; return nil })
		if err := transact(ctx, tx, id); err != nil {
			return err
		}
		armed.Store(true)
		return nil
	})
	if !lost.Load() || result.State != data.Unknown || !errors.Is(result.Err, mysql.ErrInvalidConn) || calls != 1 || hooks != 0 {
		return fmt.Errorf("expected unknown commit outcome, lost=%t result=%+v calls=%d hooks=%d", lost.Load(), result, calls, hooks)
	}
	return nil
}

type crashPublisher struct{ queue.Publisher }

func (p crashPublisher) Publish(ctx context.Context, m queue.Message) error {
	if err := p.Publisher.Publish(ctx, m); err != nil {
		return err
	}
	os.Exit(72)
	return nil
}

var retry = outbox.Config{Batch: 1, MaxSends: 3, ReceiptWait: time.Second}

func (b *bench) child(ctx context.Context, role string) error {
	var owner int
	if err := b.db.QueryRowContext(ctx, "SELECT owner FROM locks WHERE k=1").Scan(&owner); err != nil || owner != os.Getppid() {
		return errors.New("not the drill subprocess")
	}
	if role == "after-xadd" {
		d, err := b.broker()
		if err != nil {
			return err
		}
		defer d.Close()
		_, err = (outbox.Store{DB: b.db}).Relay(ctx, crashPublisher{d}, retry)
		return fmt.Errorf("did not exit after XADD: %v", err)
	}
	return b.consumeOne(ctx, notify, true)
}

func crash(ctx context.Context, role string, code int) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, exe, role)
	cmd.Stderr = os.Stderr
	var exit *exec.ExitError
	if err = cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != code {
		return fmt.Errorf("expected %s exit %d: %v", role, code, err)
	}
	return nil
}

func (b *bench) consumeOne(ctx context.Context, effect outbox.Handler, crash bool) error {
	worker, err := b.worker(effect)
	if err != nil {
		return err
	}
	d, err := b.broker()
	if err != nil {
		return err
	}
	defer d.Close()
	run, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	handled := false
	err = d.Consume(run, func(c context.Context, m queue.Message) error {
		if err := worker.Handle(c, m); err != nil {
			return err
		}
		if crash {
			os.Exit(73)
		}
		handled = true
		cancel()
		return nil
	})
	if handled && errors.Is(err, context.Canceled) {
		return nil
	}
	if err == nil {
		return errors.New("message not handled")
	}
	return err
}

func (b *bench) publish(ctx context.Context) error {
	d, err := b.broker()
	if err != nil {
		return err
	}
	defer d.Close()
	n, err := (outbox.Store{DB: b.db}).Relay(ctx, d, retry)
	if err != nil || n != 1 {
		return fmt.Errorf("expected one relay, got %d: %v", n, err)
	}
	return nil
}

type state struct {
	State                                                                    string
	Generation, Sends, Failed, Attempts0, Attempts1, Effects, PEL, Lag, XLEN int64
}

type round struct {
	*bench
	id    int64
	start time.Time
}

// Check every transition from a different SQL connection than the faulting
// writer. Do not infer delivery from SQL, or SQL effects from an ACK.
func (r round) verify(ctx context.Context, event string, want state) error {
	id := r.id
	ref := expected(id)
	var got state
	err := r.db.QueryRowContext(ctx, `
 SELECT j.state,j.generation,j.sends,j.failed_attempts,
    (SELECT COUNT(*) FROM attempts WHERE job_id=j.job_id AND generation=0),
    (SELECT COUNT(*) FROM attempts WHERE job_id=j.job_id AND generation=1),
    (SELECT COUNT(*) FROM notices WHERE id=o.id AND tenant=7 AND amount=l.amount AND generation=1)
 FROM orders o JOIN ledger l ON l.id=o.id JOIN hf_jobs j ON j.job_id=CAST(o.id AS BINARY)
 WHERE o.id=? AND o.tenant=7 AND o.balance=? AND o.version=2 AND o.enabled=0
   AND l.tenant=7 AND l.amount=? AND j.envelope=?`, id, ref.Balance, ref.Amount, ref.Envelope).Scan(
		&got.State, &got.Generation, &got.Sends, &got.Failed, &got.Attempts0, &got.Attempts1, &got.Effects)
	if err != nil {
		return fmt.Errorf("%s order fields: %w", event, err)
	}
	var ledger, attempts, effects int64
	err = r.db.QueryRowContext(ctx, `
 SELECT (SELECT COUNT(*) FROM ledger WHERE id=?),
        (SELECT COUNT(*) FROM attempts WHERE job_id=?),
        (SELECT COUNT(*) FROM notices WHERE id=?)`, id, ref.Job, id).Scan(&ledger, &attempts, &effects)
	if err != nil || ledger != 1 || attempts != got.Attempts0+got.Attempts1 || effects != got.Effects {
		return fmt.Errorf("%s ledger=%d attempts=%d effects=%d err=%v", event, ledger, attempts, effects, err)
	}
	p, err := r.peer.XPending(ctx, r.stream, group).Result()
	if err != nil {
		return err
	}
	got.PEL = p.Count
	gs, err := r.peer.XInfoGroups(ctx, r.stream).Result()
	if err != nil {
		return err
	}
	got.Lag = -1
	for _, g := range gs {
		if g.Name == group {
			got.Lag = g.Lag
		}
	}
	if got.XLEN, err = r.peer.XLen(ctx, r.stream).Result(); err != nil {
		return err
	}
	want.XLEN += (id - 1) * 3
	if got != want {
		return fmt.Errorf("%s got %+v want %+v", event, got, want)
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"utc": time.Now().UTC(), "ms": time.Since(r.start).Milliseconds(), "event": event, "id": id, "actual": got, "amount": ref.Amount, "balance": ref.Balance})
}

func (r round) recover(ctx context.Context) error {
	if err := r.deadlock(ctx, r.id); err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"utc": time.Now().UTC(), "event": "deadlock_1213", "id": r.id, "late_writes": 0, "hooks": 0, "state": "rolled_back"}); err != nil {
		return err
	}
	if err := r.uncertain(ctx, r.id); err != nil {
		return err
	}
	s := state{State: "pending"}
	if err := r.verify(ctx, "commit_reply_lost_unknown", s); err != nil {
		return err
	}
	if err := crash(ctx, "after-xadd", 72); err != nil {
		return err
	}
	s.Sends, s.Lag, s.XLEN = 1, 1, 1
	if err := r.verify(ctx, "publisher_exit_72", s); err != nil {
		return err
	}
	// A second group intentionally leaves one delivery unacknowledged.
	stream, err := r.peer.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "slow", Consumer: "audit", Streams: []string{r.stream, ">"}, Count: 1, Block: -1}).Result()
	if err != nil || len(stream) != 1 || len(stream[0].Messages) != 1 {
		return fmt.Errorf("slow group: %v", err)
	}
	ticket := stream[0].Messages[0].ID
	time.Sleep(retry.ReceiptWait)
	if err := r.publish(ctx); err != nil {
		return err
	}
	s.Sends, s.Lag, s.XLEN = 2, 2, 2
	if err := r.verify(ctx, "relay_reissue", s); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, `CREATE TRIGGER block_dead BEFORE UPDATE ON hf_jobs FOR EACH ROW
 IF NEW.state='dead' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='rejected dead letter'; END IF`); err != nil {
		return err
	}
	fail := func(ctx context.Context, tx *sql.Tx, m queue.Message) error {
		if err := notify(ctx, tx, m); err != nil {
			return err
		}
		return errors.New("fail after effect")
	}
	if err := r.consumeOne(ctx, fail, false); !errors.Is(err, &mysql.MySQLError{Number: 1644}) {
		return fmt.Errorf("expected dead-letter rejection, got %v", err)
	}
	s.Attempts0, s.PEL, s.Lag = 2, 1, 1
	if err := r.verify(ctx, "dead_letter_rejected", s); err != nil {
		return err
	}
	if _, err := r.db.ExecContext(ctx, "DROP TRIGGER block_dead"); err != nil {
		return err
	}
	// Wait for the driver's lease so the first pending ticket is reclaimed
	// before the second publication can be read.
	time.Sleep(2100 * time.Millisecond)
	if err := r.consumeOne(ctx, fail, false); err != nil {
		return err
	}
	s.State, s.Failed, s.Attempts0, s.PEL = "dead", 2, 4, 0
	if err := r.verify(ctx, "dead_letter_recovered", s); err != nil {
		return err
	}
	store := outbox.Store{DB: r.db}
	key := strconv.FormatInt(r.id, 10)
	if err := store.Replay(ctx, key); err != nil {
		return err
	}
	if err := r.consumeOne(ctx, notify, false); err != nil {
		return err
	}
	s = state{State: "pending", Generation: 1, Attempts0: 5, XLEN: 2}
	if err := r.verify(ctx, "stale_ticket_ignored", s); err != nil {
		return err
	}
	if err := r.publish(ctx); err != nil {
		return err
	}
	if err := crash(ctx, "before-ack", 73); err != nil {
		return err
	}
	s.State, s.Sends, s.Attempts1, s.Effects, s.PEL, s.XLEN = "done", 1, 1, 1, 1, 3
	if err := r.verify(ctx, "worker_exit_73", s); err != nil {
		return err
	}
	if err := r.consumeOne(ctx, notify, false); err != nil {
		return err
	}
	if err := store.Replay(ctx, key); !errors.Is(err, outbox.ErrNotReplayable) {
		return fmt.Errorf("expected rejection of replay after done, got %v", err)
	}
	s.PEL, s.Attempts1 = 0, 2
	if err := r.verify(ctx, "worker_recovered", s); err != nil {
		return err
	}
	p, err := r.peer.XPending(ctx, r.stream, "slow").Result()
	if err != nil || p.Count != 1 || p.Lower != ticket {
		return fmt.Errorf("slow ticket lost: %+v err=%v", p, err)
	}
	entries, err := r.peer.XRange(ctx, r.stream, ticket, ticket).Result()
	if err != nil || len(entries) != 1 || entries[0].Values["message"] != expected(r.id).Envelope {
		return fmt.Errorf("slow message changed: %v", err)
	}
	n, err := r.peer.XAck(ctx, r.stream, "slow", ticket).Result()
	if err != nil || n != 1 {
		return fmt.Errorf("slow group ACK: n=%d err=%v", n, err)
	}
	// Read and acknowledge the two remaining messages of this round.
	rest, err := r.peer.XReadGroup(ctx, &redis.XReadGroupArgs{Group: "slow", Consumer: "audit", Streams: []string{r.stream, ">"}, Count: 2, Block: -1}).Result()
	if err != nil || len(rest) != 1 || len(rest[0].Messages) != 2 {
		return fmt.Errorf("slow drain: %v", err)
	}
	for _, m := range rest[0].Messages {
		if n, err := r.peer.XAck(ctx, r.stream, "slow", m.ID).Result(); err != nil || n != 1 {
			return fmt.Errorf("slow drain ACK: n=%d err=%v", n, err)
		}
	}
	return r.verify(ctx, "slow_group_drained", s)
}

func (b *bench) drill(ctx context.Context) error {
	if _, err := b.db.ExecContext(ctx, "CREATE TABLE locks (k INT PRIMARY KEY,n INT,owner INT) ENGINE=InnoDB"); err != nil {
		return err
	}
	for i := 1; i <= 8; i++ {
		if _, err := b.db.ExecContext(ctx, "INSERT INTO locks VALUES(?,0,?)", i, os.Getpid()); err != nil {
			return err
		}
	}
	if err := b.peer.XGroupCreate(ctx, b.stream, "slow", "0").Err(); err != nil {
		return err
	}
	for id := int64(1); id <= 3; id++ {
		run, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := (round{b, id, time.Now()}).recover(run)
		cancel()
		if err != nil {
			return fmt.Errorf("round %d: %w", id, err)
		}
	}
	return nil
}

// Negative controls use an independently initialized database. Each mutation
// is visible only to the checking transaction and is unconditionally rolled
// back. A driver error or any other unexpected failure is not a detection.
func (b *bench) negative(ctx context.Context) error {
	result := data.Within(ctx, b.db, func(tx *data.Scope) error { return transact(ctx, tx, 1) })
	if result.State != data.Committed || result.Err != nil {
		return fmt.Errorf("control transaction: %+v", result)
	}
	if err := b.publish(ctx); err != nil {
		return err
	}
	if err := b.consumeOne(ctx, notify, false); err != nil {
		return err
	}
	if err := b.check(ctx, []string{"1"}, true); err != nil {
		return err
	}
	for _, fault := range []struct {
		sql  string
		want error
	}{
		{"DELETE FROM orders WHERE id=1", errMissing},
		{"INSERT INTO notices SELECT * FROM notices WHERE id=1", errDuplicate},
		{"UPDATE ledger SET amount=amount+1 WHERE id=1", errMismatch},
		{"UPDATE hf_jobs SET generation=generation+1 WHERE job_id='1'", errMismatch},
		{"UPDATE hf_jobs SET failed_attempts=1 WHERE job_id='1'", errMismatch},
	} {
		tx, err := b.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		changed, err := tx.ExecContext(ctx, fault.sql)
		if err != nil {
			tx.Rollback()
			return err
		}
		n, err := changed.RowsAffected()
		if err != nil || n != 1 {
			tx.Rollback()
			return fmt.Errorf("injection affected %d rows: %v", n, err)
		}
		detected := checkRows(ctx, tx, 1, 1, json.NewEncoder(io.Discard))
		if err := tx.Rollback(); err != nil {
			return err
		}
		if !errors.Is(detected, fault.want) {
			return fmt.Errorf("mutation %q: got %v want %v", fault.sql, detected, fault.want)
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"utc": time.Now().UTC(), "injected": fault.sql, "detected": detected.Error()}); err != nil {
			return err
		}
	}
	return b.check(ctx, []string{"1"}, false)
}
