// Command order runs the transactional side of the synthetic soak. It never
// accepts a DSN or a remote address. Each run owns a new database and stream.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/hyperf/hf/data"
	"github.com/hyperf/hf/queue"
	"github.com/hyperf/hf/queue/outbox"
	"github.com/hyperf/hf/queue/redisstream"
	"github.com/redis/go-redis/v9"
)

const (
	group = "notify"
	job   = "refund.notify"
)

type bench struct {
	db     *sql.DB
	config *mysql.Config
	peer   *redis.Client
	stream string
}

func local() (string, string, error) {
	dir, run := os.Getenv("SOAK_DIR"), os.Getenv("SOAK_RUN")
	path, err := filepath.EvalSymlinks(dir)
	if err != nil || path != dir || !filepath.IsAbs(dir) || !regexp.MustCompile(`^[a-z0-9]{1,32}$`).MatchString(run) {
		return "", "", errors.New("require private absolute SOAK_DIR and alphanumeric SOAK_RUN")
	}
	for name, mode := range map[string]os.FileMode{"": os.ModeDir, ".hf-soak": 0, "mysql.sock": os.ModeSocket, "redis.sock": os.ModeSocket} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if err != nil || info.Mode().Type() != mode || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Getuid()) || (name == "" && info.Mode().Perm() != 0700) {
			return "", "", fmt.Errorf("unsafe soak directory or socket %q", name)
		}
	}
	marker, err := os.ReadFile(filepath.Join(dir, ".hf-soak"))
	if err != nil || string(marker) != dir+"\n" {
		return "", "", errors.New("invalid .hf-soak marker")
	}
	return dir, run, nil
}

func openDB(cfg *mysql.Config) (*sql.DB, error) {
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(connector), nil
}

func connect(ctx context.Context, init bool) (*bench, error) {
	dir, run, err := local()
	if err != nil {
		return nil, err
	}
	cfg := mysql.NewConfig()
	cfg.User, cfg.Net, cfg.Addr = "root", "unix", filepath.Join(dir, "mysql.sock")
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 3*time.Second, 10*time.Second, 3*time.Second
	peer := redis.NewClient(&redis.Options{Addr: filepath.Join(dir, "redis.sock"), Network: "unix", Protocol: 2, MaxRetries: -1, ContextTimeoutEnabled: true})
	b := &bench{config: cfg, peer: peer, stream: "soak:" + run + ":refund"}
	ready := false
	defer func() {
		if !ready {
			b.close()
		}
	}()
	sockets, err := peer.ConfigGet(ctx, "unixsocket").Result()
	if err != nil || sockets["unixsocket"] != peer.Options().Addr {
		return nil, fmt.Errorf("redis socket verification failed: %v", err)
	}
	ports, err := peer.ConfigGet(ctx, "port").Result()
	if err != nil || ports["port"] != "0" {
		return nil, errors.New("require socket-only Redis")
	}
	admin, err := openDB(cfg)
	if err != nil {
		return nil, err
	}
	defer admin.Close()
	var sock string
	var localOnly int
	if err = admin.QueryRowContext(ctx, "SELECT @@socket,@@skip_networking").Scan(&sock, &localOnly); err != nil || sock != cfg.Addr || localOnly != 1 {
		return nil, fmt.Errorf("mysql socket verification failed: %v", err)
	}
	cfg.DBName = "soak_" + run
	if init {
		n, err := peer.Exists(ctx, b.stream).Result()
		if err != nil || n != 0 {
			return nil, fmt.Errorf("stream not fresh: count=%d err=%v", n, err)
		}
		if _, err = admin.ExecContext(ctx, "CREATE DATABASE "+cfg.DBName); err != nil {
			return nil, err
		}
	}
	b.db, err = openDB(cfg)
	if err != nil {
		return nil, err
	}
	b.db.SetMaxOpenConns(16)
	b.db.SetMaxIdleConns(4)
	if init {
		for _, schema := range []string{
			"CREATE TABLE orders (id BIGINT PRIMARY KEY, tenant INT NOT NULL,balance INT NOT NULL,version INT NOT NULL,enabled BOOLEAN NOT NULL) ENGINE=InnoDB",
			"CREATE TABLE ledger (id BIGINT NOT NULL, tenant INT NOT NULL,amount INT NOT NULL, KEY(id)) ENGINE=InnoDB",
			"CREATE TABLE notices (id BIGINT NOT NULL, tenant INT NOT NULL,amount INT NOT NULL,generation BIGINT NOT NULL, KEY(id)) ENGINE=InnoDB",
			"CREATE TABLE attempts (job_id VARBINARY(255) NOT NULL,generation BIGINT NOT NULL, KEY(job_id)) ENGINE=InnoDB",
			outbox.Schema,
		} {
			if _, err = b.db.ExecContext(ctx, schema); err != nil {
				return nil, err
			}
		}
		if err = peer.XGroupCreateMkStream(ctx, b.stream, group, "0").Err(); err != nil {
			return nil, err
		}
	}
	if err = b.db.PingContext(ctx); err != nil {
		return nil, err
	}
	ready = true
	return b, nil
}
func (b *bench) close() {
	if b.db != nil {
		b.db.Close()
	}
	b.peer.Close()
}

type refund struct{ Order, Tenant, Amount int64 }

func transact(ctx context.Context, tx *data.Scope, id int64) error {
	r := refund{id, 7, id%97 + 1}
	if _, err := tx.ExecContext(ctx, "INSERT INTO orders VALUES(?,?,100,1,1)", id, r.Tenant); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "UPDATE orders SET balance=balance-?,version=version+1,enabled=0 WHERE id=? AND tenant=? AND version=1 AND balance>=?", r.Amount, id, r.Tenant, r.Amount)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("refund rejected id=%d affected=%d err=%v", id, n, err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO ledger VALUES(?,?,?)", id, r.Tenant, r.Amount); err != nil {
		return err
	}
	msg, err := queue.NewMessage(strconv.FormatInt(id, 10), job, r)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, msg)
}

func (b *bench) order(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.URL.Query().Get("id"), 10, 64)
	if err != nil || id <= 0 {
		http.Error(w, "invalid id", 400)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	outcome := data.Within(ctx, b.db, func(tx *data.Scope) error { return transact(ctx, tx, id) })
	if outcome.State != data.Committed || outcome.Err != nil {
		log.Printf("id=%d state=%s err=%v", id, outcome.State, outcome.Err)
		http.Error(w, string(outcome.State), 500)
		return
	}
	fmt.Fprint(w, id)
}

func notify(ctx context.Context, tx *sql.Tx, msg queue.Message) error {
	var r refund
	if err := json.Unmarshal(msg.Payload, &r); err != nil || strconv.FormatInt(r.Order, 10) != msg.ID || r.Tenant != 7 || r.Amount <= 0 {
		return queue.Permanent(queue.ErrInvalid)
	}
	_, err := tx.ExecContext(ctx, "INSERT INTO notices VALUES(?,?,?,?)", r.Order, r.Tenant, r.Amount, msg.Generation)
	return err
}

func (b *bench) worker(effect outbox.Handler) (*queue.Worker, error) {
	store := outbox.Store{DB: b.db}
	handle := store.Wrap(effect)
	var registry queue.Registry
	if err := registry.Handle(job, func(ctx context.Context, msg queue.Message) error {
		// This audit write deliberately outlives a rolled-back handler transaction.
		if _, err := b.db.ExecContext(ctx, "INSERT INTO attempts VALUES(?,?)", msg.ID, msg.Generation); err != nil {
			return err
		}
		return handle(ctx, msg)
	}); err != nil {
		return nil, err
	}
	return queue.NewWorker(&registry, queue.Policy{Attempts: 2, Timeout: 2 * time.Second, Backoff: 50 * time.Millisecond, DeadLetter: store.DeadLetter})
}

func (b *bench) broker() (*redisstream.Driver, error) {
	return redisstream.New(redisstream.Config{Client: b.peer, Stream: b.stream, Group: group, Idle: 2 * time.Second})
}

func (b *bench) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	driver, err := b.broker()
	if err != nil {
		return err
	}
	defer driver.Close()
	worker, err := b.worker(notify)
	if err != nil {
		return err
	}
	joined := make(chan error, 1)
	go func() {
		store := outbox.Store{DB: b.db}
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				joined <- nil
				return
			case <-ticker.C:
				_, err := store.Relay(ctx, driver, outbox.Config{Batch: 64, MaxSends: 3, ReceiptWait: 10 * time.Second})
				if err != nil {
					joined <- err
					return
				}
			}
		}
	}()
	err = worker.Run(ctx, driver)
	cancel()
	return errors.Join(err, <-joined)
}

func (b *bench) metrics(w http.ResponseWriter, r *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	db := b.db.Stats()
	stats := map[string]any{"heap": m.HeapAlloc, "gc": m.NumGC, "goroutines": runtime.NumGoroutine(), "db_open": db.OpenConnections, "db_wait": db.WaitCount, "db_in_use": db.InUse}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	groups, err := b.peer.XInfoGroups(ctx, b.stream).Result()
	if err != nil || len(groups) != 1 || groups[0].Name != group {
		http.Error(w, "missing or unexpected group", 500)
		return
	}
	stats["pending"], stats["lag"], stats["consumers"] = groups[0].Pending, groups[0].Lag, groups[0].Consumers
	length, err := b.peer.XLen(ctx, b.stream).Result()
	if err != nil {
		http.Error(w, "stream unavailable", 500)
		return
	}
	stats["xlen"] = length
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (b *bench) serve(ctx context.Context, consumer bool) error {
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", b.metrics)
	addr := "127.0.0.1:18781"
	done := make(chan error, 1)
	if consumer {
		addr = "127.0.0.1:18783"
		go func() { done <- b.run(run); cancel() }()
	} else {
		mux.HandleFunc("GET /order", b.order)
		done <- nil
	}
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	httpDone := make(chan error, 1)
	go func() { httpDone <- server.ListenAndServe(); cancel() }()
	<-run.Done()
	stop, finish := context.WithTimeout(context.Background(), 5*time.Second)
	defer finish()
	err := server.Shutdown(stop)
	if e := <-httpDone; !errors.Is(e, http.ErrServerClosed) {
		err = errors.Join(err, e)
	}
	if e := <-done; e != nil && !(ctx.Err() != nil && errors.Is(e, context.Canceled)) {
		err = errors.Join(err, e)
	}
	return err
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.LUTC | log.Lmicroseconds)
	if err := execute(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}
func execute(args []string) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if len(args) == 0 {
		return errors.New("expected init, server, worker, check, evidence, negative or drill")
	}
	cmd := args[0]
	b, err := connect(ctx, cmd == "init" || cmd == "drill" || cmd == "negative")
	if err != nil {
		return err
	}
	defer b.close()
	switch cmd {
	case "init":
		return nil
	case "server", "worker":
		return b.serve(ctx, cmd == "worker")
	case "check", "evidence":
		return b.check(ctx, args[1:], cmd == "evidence")
	case "negative":
		return b.negative(ctx)
	case "after-xadd", "before-ack":
		return b.child(ctx, cmd)
	case "drill":
		return b.drill(ctx)
	default:
		return errors.New("invalid order command")
	}
}
