// The control and treatment pairs have distinct listeners, pools and breakers.
// Both front ends observe the final status through HF's termination event.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hyperf/hf/discovery"
	"github.com/hyperf/hf/governance"
	"github.com/hyperf/hf/rpc"
	"github.com/hyperf/hf/telemetry"
	"github.com/hyperf/hf/web"
)

var (
	recorder                                    = telemetry.NewRecorder(traceDispatch)
	active, received, finished, alerts, dropped atomic.Int64
	validID                                     = regexp.MustCompile("^[0-9]{1,15}$")
)

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// Record long calls on each side of the loopback connection. A deadline
// alone cannot distinguish pre-transport, peer and response-side delays.
func (l traceLog) observeSlow(stage, id string, start time.Time) {
	elapsed := time.Since(start)
	if elapsed >= 50*time.Millisecond {
		fmt.Fprintf(os.Stderr, "role=%s id=%s phase=%s start_ns=%d elapsed_us=%d\n",
			l.role, id, stage, start.UnixNano(), elapsed.Microseconds())
	}
}

func report(w http.ResponseWriter, _ *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	s := recorder.Snapshot()
	if err := json.NewEncoder(w).Encode(map[string]any{
		"pid": os.Getpid(), "heap": m.HeapAlloc, "gc": m.NumGC, "goroutines": runtime.NumGoroutine(),
		"active": active.Load(), "received": received.Load(), "finished": finished.Load(),
		"alerts": alerts.Load(), "dropped": dropped.Load(), "spans": s.Calls, "errors": s.Errors,
	}); err != nil {
		dropped.Add(1)
	}
}

type events struct{}

func (events) Dispatch(_ context.Context, name string, v any) error {
	if name == web.Terminated {
		e := v.(*web.RequestEvent)
		if e.Err != nil {
			dropped.Add(1)
		}
		if e.Response.Status >= 500 {
			alerts.Add(1)
		}
		fmt.Println(e.Request.URL.Query().Get("id"), e.Response.Status)
		finished.Add(1)
	}
	return nil
}

type input struct {
	ID   string
	Mode string
}

func peer(mux *http.ServeMux, log traceLog) {
	s, err := rpc.NewServer(time.Second, recorder)
	must(err)
	must(s.Handle("/quote", func(ctx context.Context, b json.RawMessage) (any, error) {
		p := ctx.Value(peerKey{}).(*peerTrace)
		p.enter = micros(p.start)
		defer func() { p.leave = micros(p.start) }()
		var in input
		if err := json.Unmarshal(b, &in); err != nil || in.ID != telemetry.Current(ctx).RequestID {
			return nil, errors.New("id mismatch")
		}
		active.Add(1)
		defer active.Add(-1)
		if in.Mode == "hold" {
			time.Sleep(120 * time.Millisecond)
		}
		finished.Add(1)
		return in.ID, nil
	}))
	mux.HandleFunc("POST /drain", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-s.BeginHTTPDrain():
			w.WriteHeader(200)
		default:
			w.WriteHeader(202)
		}
	})
	mux.HandleFunc("POST /rpc", func(w http.ResponseWriter, r *http.Request) {
		p := newPeerTrace()
		received.Add(1)
		id := r.Header.Get("X-Soak-Id")
		defer p.report(log, id, spanID(r))

		fmt.Println(id)
		switch r.Header.Get("X-Soak-Mode") {
		case "fail":
			w.WriteHeader(503)
		case "slow":
			select {
			case <-r.Context().Done():
			case <-time.After(400 * time.Millisecond):
				w.WriteHeader(504)
			}
		default:
			s.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, p)))
		}
	})
}

type requestKey struct{}

func gateway(mux *http.ServeMux, addr string, log traceLog) {
	pool := discovery.New()
	must(pool.Replace([]discovery.Node{{URL: "http://" + addr + "/rpc"}}))
	breaker, err := governance.NewBreaker(1, 250*time.Millisecond)
	must(err)
	c := rpc.Client{Recorder: recorder, Transport: transport{&http.Transport{}}, Timeout: 200 * time.Millisecond, Policy: governance.Policy{Breaker: breaker, Attempts: 2, Backoff: 10 * time.Millisecond}}
	handle := func(r *http.Request) (web.Response, error) {
		received.Add(1)
		active.Add(1)
		defer active.Add(-1)
		q := r.URL.Query()
		in := input{q.Get("id"), q.Get("mode")}
		if !validID.MatchString(in.ID) {
			return web.Text(400, "invalid"), nil
		}
		if in.Mode == "business" {
			return web.Text(422, in.ID), nil
		}
		nodes := pool
		if in.Mode == "empty" {
			nodes = discovery.New()
		}
		call := &requestTrace{input: in, log: log}
		ctx := telemetry.With(context.WithValue(r.Context(), requestKey{}, call), telemetry.Meta{RequestID: in.ID})
		defer call.report()
		defer log.observeSlow("gateway", in.ID, time.Now())
		reply, err := c.CallWithPool(ctx, rpc.Call{Method: "/quote", Params: in, Idempotent: true}, nodes, nil)
		switch {
		case errors.Is(err, governance.ErrOpen):
			return web.Text(503, "open"), nil
		case errors.Is(err, discovery.ErrNoNodes):
			return web.Text(503, "empty"), nil
		case errors.Is(err, context.DeadlineExceeded):
			return web.Text(504, "deadline"), nil
		case errors.Is(err, rpc.HTTPError(503)):
			return web.Text(503, "peer"), nil
		case err != nil:
			return web.Text(502, "other"), nil
		}
		var value string
		if json.Unmarshal(reply.Result, &value) != nil || value != in.ID {
			return web.Text(502, "mismatch"), nil
		}
		return web.Text(200, value), nil
	}
	routes := make([]web.Route, 1000)
	for i := range routes {
		routes[i] = web.Route{Method: "GET", Pattern: fmt.Sprintf("/q%d/{key}", i), Handle: handle}
	}
	app, err := web.New(events{}, routes, nil)
	must(err)
	mux.Handle("/", app)
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("use control, target, control-peer or target-peer")
	}
	ports := map[string]string{"control": "18784", "target": "18785", "control-peer": "18786", "target-peer": "18787"}
	role := os.Args[1]
	if ports[role] == "" {
		log.Fatal("unknown role")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", report)
	trace := traceLog{role, os.Stderr}
	if p := ports[role+"-peer"]; p != "" {
		gateway(mux, "127.0.0.1:"+p, trace)
	} else {
		peer(mux, trace)
	}
	srv := http.Server{Addr: "127.0.0.1:" + ports[role], Handler: mux, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		must(err)
	case <-ctx.Done():
	}
	limit, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	must(srv.Shutdown(limit))
	if err := <-done; err != http.ErrServerClosed {
		must(err)
	}
}
