// Command tasks exercises HF's starter task worker and cache on the disposable
// Unix-socket Redis created by dependencies.sh. Each run has its own prefix.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hyperf/hf/cache"
	"github.com/hyperf/hf/internal/errutil"
	"github.com/hyperf/hf/starter/tasks"
	"github.com/redis/go-redis/v9"
)

const exclusive = true

type probe struct {
	db     *redis.Client
	jobs   *tasks.Tasks
	store  *cache.Store
	prefix string
	last   atomic.Value
}

func open(ctx context.Context, run, purpose string) (*probe, error) {
	dir := os.Getenv("SOAK_DIR")
	socket := filepath.Join(dir, "redis.sock")
	real, err := filepath.EvalSymlinks(socket)
	mark, e := os.ReadFile(filepath.Join(dir, ".hf-soak"))
	stat, s := os.Stat(dir)
	if !regexp.MustCompile("^[a-z0-9]{1,24}$").MatchString(run) || !filepath.IsAbs(dir) || err != nil || real != socket || e != nil || string(mark) != dir+"\n" || s != nil || stat.Mode().Perm() != 0700 {
		return nil, errors.New("require SOAK_RUN and private SOAK_DIR from dependencies.sh")
	}
	db := redis.NewClient(&redis.Options{Network: "unix", Addr: socket, MaxRetries: -1, ContextTimeoutEnabled: true})
	check := func(key, want string) bool {
		v, err := db.ConfigGet(ctx, key).Result()
		return err == nil && v[key] == want
	}
	if !check("dir", filepath.Join(dir, "redis")) || !check("port", "0") || !check("unixsocket", socket) {
		db.Close()
		return nil, errors.New("unverified Redis")
	}
	ns := "soak-" + purpose + "-" + run
	jobs, err := tasks.NewExclusive(db, ns, nil, tasks.Retention{})
	if err != nil {
		db.Close()
		return nil, err
	}
	store, err := cache.New(db, ns)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &probe{db: db, jobs: jobs, store: store, prefix: ns + ":tasks|"}, nil
}

func (p *probe) exercise(ctx context.Context, id string) error {
	row, err := p.submit(ctx, id, "tea-"+id)
	if err != nil {
		return err
	}
	// Invalidate a pending fill from inside the loader. It must lose ownership,
	// and even the caller of Remember must not receive that stale value.
	stale, err := p.store.Remember(ctx, id, time.Minute, func(c context.Context) ([]byte, error) {
		return []byte("stale"), p.store.Delete(c, id)
	})
	if !errors.Is(err, cache.ErrLost) || stale != nil {
		return fmt.Errorf("invalidation %s: %q, %v", id, stale, err)
	}
	if _, hit, e := p.store.Get(ctx, id); e != nil || hit {
		return fmt.Errorf("stale fill %s: hit=%v, %v", id, hit, e)
	}
	if err = p.store.Set(ctx, id, []byte(row.Value), time.Minute); err != nil {
		return err
	}
	fresh, hit, err := p.store.Get(ctx, id)
	if err != nil || !hit || string(fresh) != row.Value {
		return fmt.Errorf("fresh fill %s: %q, %v", id, fresh, err)
	}
	row.Cache = string(fresh)
	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	ok, err := p.db.HSetNX(ctx, p.prefix+"audit", id, raw).Result()
	if err != nil || !ok {
		return fmt.Errorf("duplicate or missing evidence %s: %v", id, err)
	}
	p.last.Store(id)
	return nil
}

// Read just the stable counters. Redis 8 adds fields that older typed
// XINFO STREAM decoders reject, such as idmp-duration.
var entriesAdded = redis.NewScript(`
local info=redis.call('XINFO','STREAM',KEYS[1])
for i=1,#info,2 do
 if info[i]=='entries-added' then return info[i+1] end
end
return redis.error_reply('missing entries-added')`)

func (p *probe) metrics(ctx context.Context) (map[string]int64, error) {
	stream := p.prefix + "stream"
	added, err := entriesAdded.Run(ctx, p.db, []string{stream}).Int64()
	if err != nil {
		return nil, err
	}
	groups, err := p.db.XInfoGroups(ctx, stream).Result()
	if err != nil || len(groups) != 1 || groups[0].Name != "jobs" {
		return nil, fmt.Errorf("unexpected consumer groups: %v %v", groups, err)
	}
	g := groups[0]
	pipe := p.db.Pipeline()
	length := pipe.XLen(ctx, stream)
	pending := pipe.XPending(ctx, stream, "jobs")
	dead := pipe.ZCard(ctx, p.prefix+"dead")
	due := pipe.ZCard(ctx, p.prefix+"due")
	audited := pipe.HLen(ctx, p.prefix+"audit")
	oldest := pipe.ZRangeWithScores(ctx, p.prefix+"due", 0, 0)
	now := pipe.Time(ctx)
	id, _ := p.last.Load().(string)
	result := pipe.PTTL(ctx, p.prefix+"result|"+id)
	success := pipe.PTTL(ctx, p.prefix+"job|"+id)
	if _, err = pipe.Exec(ctx); err != nil {
		return nil, err
	}
	var age int64
	if len(oldest.Val()) != 0 {
		age = max(0, now.Val().UnixMilli()-int64(oldest.Val()[0].Score))
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	pool := p.db.PoolStats()
	return map[string]int64{
		"heap": int64(mem.HeapAlloc), "gc": int64(mem.NumGC), "goroutines": int64(runtime.NumGoroutine()),
		"db_open": int64(pool.TotalConns), "db_wait": int64(pool.WaitCount),
		"xlen": length.Val(), "entries_added": added, "pending": pending.Val().Count, "lag": g.Lag, "consumers": g.Consumers,
		"due": due.Val(), "overdue_ms": age, "dead": dead.Val(), "audited": audited.Val(),
		"latest_result_pttl_ms": millis(result.Val()), "latest_job_pttl_ms": millis(success.Val()),
	}, nil
}
func millis(d time.Duration) int64 {
	if d < 0 {
		return int64(d)
	} // go-redis preserves Redis sentinels -1/-2.
	return d.Milliseconds()
}

// Consumer retirement can fail after a normal cancellation. Preserve the
// whole error tree unless cancellation was the only cause.
func workerExit(err error) error {
	if errutil.Only(err, context.Canceled) {
		return nil
	}
	return err
}

func (p *probe) serve(ctx context.Context) error {
	ln, err := net.Listen("tcp", "127.0.0.1:18782")
	if err != nil {
		return err
	}
	defer ln.Close()
	if err = p.claim(ctx); err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /task", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if !valid(id) {
			http.Error(w, "id", http.StatusBadRequest)
			return
		}
		call, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := p.exercise(call, id); err != nil {
			log.Printf("id=%s %v", id, err)
			http.Error(w, "task", 500)
			return
		}
		fmt.Fprint(w, id)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		stats, err := p.metrics(r.Context())
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(stats)
	})
	server := &http.Server{Handler: mux, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	worker, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- p.jobs.Work(worker) }()
	httpDone := make(chan error, 1)
	go func() { httpDone <- server.Serve(ln) }()
	select {
	case <-ctx.Done():
	case err = <-httpDone:
	case err = <-done:
		done = nil
	}
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = errors.Join(err, server.Shutdown(drain))
	stop()
	if done != nil {
		select {
		case e := <-done:
			err = errors.Join(err, workerExit(e))
		case <-drain.Done():
			return errors.Join(err, drain.Err())
		}
	}
	if err == nil {
		_, err = p.retired(drain)
	}
	return err
}

func (p *probe) retired(ctx context.Context) (map[string]int64, error) {
	stats, err := p.metrics(ctx)
	if err != nil {
		return nil, err
	}
	for _, key := range []string{"consumers", "xlen", "pending", "lag", "due", "dead"} {
		if stats[key] != 0 {
			return nil, fmt.Errorf("worker stopped with %s=%d", key, stats[key])
		}
	}
	return stats, nil
}

func (p *probe) claim(ctx context.Context) error {
	ok, err := p.db.SetNX(ctx, p.prefix+"owner", os.Getpid(), 0).Result()
	if !ok || err != nil {
		return fmt.Errorf("require fresh task namespace %s: %v", p.prefix, err)
	}
	return nil
}

func valid(id string) bool {
	n, err := strconv.Atoi(id)
	return err == nil && n > 0 && strconv.Itoa(n) == id
}

func run(ctx context.Context, args []string) error {
	if len(args) < 1 || !strings.Contains(" server ttl preview check export drill crash ", " "+args[0]+" ") {
		return errors.New("usage: tasks server | check N | export N | ttl | preview | drill")
	}
	mode := args[0]
	purpose := "load"
	if mode == "ttl" || mode == "preview" || mode == "drill" {
		purpose = mode
	} else if mode == "crash" {
		purpose = "drill"
	}
	p, err := open(ctx, os.Getenv("SOAK_RUN"), purpose)
	if err != nil {
		return err
	}
	defer p.db.Close()
	switch mode {
	case "server":
		return p.serve(ctx)
	case "check", "export":
		if len(args) != 2 || !valid(args[1]) {
			return errors.New("require positive planned count")
		}
		n, _ := strconv.Atoi(args[1])
		return p.check(ctx, n, mode == "export")
	case "ttl", "preview":
		return p.ttl(ctx, mode == "preview")
	case "crash":
		return p.crash(ctx)
	case "drill":
		return p.drill(ctx)
	}
	return errors.New("unknown command")
}

func main() {
	log.SetFlags(log.LstdFlags | log.LUTC)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}
