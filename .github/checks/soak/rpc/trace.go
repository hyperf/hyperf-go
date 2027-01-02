package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperf/hf/telemetry"
)

// One compact line per side per wire attempt, interleaved with stderr.
// Match by role pair + synthetic ID + HF's existing 16-digit attempt span.
// Unix ns anchors are for correlation. Durations are monotonic microseconds.
// -1 is a missing event. Neither request/response data nor full headers are logged.
type traceLog struct {
	role string
	out  io.Writer
}

func (l traceLog) emit(line string) {
	if _, err := io.WriteString(l.out, line); err != nil {
		dropped.Add(1)
	}
}

func micros(start time.Time) int64 { return time.Since(start).Microseconds() }

func spanID(r *http.Request) string {
	raw := r.Header.Get("Traceparent")
	if len(raw) == 55 && (telemetry.Meta{Traceparent: raw}).Valid() {
		return raw[36:52]
	}
	return "-"
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "cancel"
	case errors.Is(err, io.EOF):
		return "eof"
	default:
		return "error"
	}
}

type peerKey struct{}
type peerTrace struct {
	start                              time.Time
	dispatch, deadlineMS, enter, leave int64
	result, ctx                        string
}

func newPeerTrace() *peerTrace {
	return &peerTrace{start: time.Now(), dispatch: -1, deadlineMS: -1, enter: -1, leave: -1, result: "-", ctx: "-"}
}

// HF ends its server span synchronously before returning to the HTTP handler,
// including when the inherited deadline expires before /quote is entered.
func traceDispatch(ctx context.Context, s telemetry.CompletedSpan) {
	if s.Role != "server" {
		return
	}
	if p, ok := ctx.Value(peerKey{}).(*peerTrace); ok {
		p.dispatch = s.Start.Sub(p.start).Microseconds()
		p.deadlineMS = telemetry.Current(ctx).DeadlineMS
		p.result, p.ctx = s.Outcome, outcome(ctx.Err())
	}
}

func (p *peerTrace) report(log traceLog, id, span string) {
	end := micros(p.start)
	if !validID.MatchString(id) {
		id = "-"
	}
	log.observeSlow("peer", id, p.start)
	// P role id span start_ns dispatch_us deadline_ms quote_in_us quote_out_us handler_end_us span_result ctx
	log.emit(fmt.Sprintf("P %s %s %s %d %d %d %d %d %d %s %s\n",
		log.role, id, span, p.start.UnixNano(), p.dispatch, p.deadlineMS, p.enter, p.leave, end, p.result, p.ctx))
}

type transport struct {
	inner http.RoundTripper
}

type requestTrace struct {
	input
	log traceLog
	// HF makes these transport attempts sequentially within one call.
	attempts []*attemptTrace
}

type attemptTrace struct {
	start time.Time
	ctx   context.Context
	span  string
	// net/http may deliver hooks concurrently, even after RoundTrip returns.
	conn, write, first        atomic.Int64
	reused, writeFailed       atomic.Bool
	header, end               int64
	stage, result, contextErr string
	status                    int
	done                      sync.Once
}

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	call := r.Context().Value(requestKey{}).(*requestTrace)
	a := &attemptTrace{start: time.Now(), ctx: r.Context(), span: spanID(r), header: -1}
	call.attempts = append(call.attempts, a)
	defer call.log.observeSlow("transport", call.ID, a.start)
	a.conn.Store(-1)
	a.write.Store(-1)
	a.first.Store(-1)
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { a.reused.Store(info.Reused); a.conn.Store(micros(a.start)) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			a.writeFailed.Store(info.Err != nil)
			a.write.Store(micros(a.start))
		},
		GotFirstResponseByte: func() { a.first.Store(micros(a.start)) },
	}
	r = r.Clone(httptrace.WithClientTrace(r.Context(), trace))
	r.Header.Set("X-Soak-Id", call.ID)
	r.Header.Set("X-Soak-Mode", call.Mode)
	resp, err := t.inner.RoundTrip(r)
	if err != nil {
		a.finish("transport", err)
		return resp, err
	}
	a.header, a.status = micros(a.start), resp.StatusCode
	resp.Body = &observedBody{ReadCloser: resp.Body, trace: a}
	return resp, nil
}

func (a *attemptTrace) finish(stage string, err error) {
	a.done.Do(func() {
		a.end = micros(a.start)
		a.stage, a.result, a.contextErr = stage, outcome(err), outcome(a.ctx.Err())
	})
}

// Delay formatting and file I/O until CallWithPool has decided the outcome.
// The terminal context must be captured earlier, before the RPC cancels it.
func (call *requestTrace) report() {
	for i, a := range call.attempts {
		deadline, _ := a.ctx.Deadline()
		// H role id span attempt start_ns remaining_us conn_us reused wrote_us write_failed
		//   first_byte_us headers_us HTTP_status terminal_us stage outcome context
		call.log.emit(fmt.Sprintf("H %s %s %s %d %d %d %d %t %d %t %d %d %d %d %s %s %s\n",
			call.log.role, call.ID, a.span, i+1, a.start.UnixNano(), deadline.Sub(a.start).Microseconds(),
			a.conn.Load(), a.reused.Load(), a.write.Load(), a.writeFailed.Load(), a.first.Load(),
			a.header, a.status, a.end, a.stage, a.result, a.contextErr))
	}
}

type observedBody struct {
	io.ReadCloser
	trace *attemptTrace
}

func (b *observedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.trace.finish("body", err)
	}
	return n, err
}

func (b *observedBody) Close() error {
	err := b.ReadCloser.Close()
	b.trace.finish("close", err)
	return err
}
