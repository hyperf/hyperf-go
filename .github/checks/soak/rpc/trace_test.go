package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestExpiredAtPeer(t *testing.T) {
	var events strings.Builder
	mux := http.NewServeMux()
	peer(mux, traceLog{"control-peer", &events})
	deadline := time.Now().Add(-time.Second).UnixMilli()
	req := httptest.NewRequest(http.MethodPost, "/rpc", strings.NewReader(fmt.Sprintf(
		`{"jsonrpc":"2.0","method":"/quote","params":{"ID":"7"},"id":"7","context":{"request_id":"7","deadline_ms":%d}}`, deadline)))
	req.Header.Set("X-Soak-Id", "7")
	res := httptest.NewRecorder()
	before := recorder.Snapshot()
	entries, quotes := received.Load(), finished.Load()
	mux.ServeHTTP(res, req)
	after := recorder.Snapshot()
	entries = received.Load() - entries
	quotes = finished.Load() - quotes
	t.Logf("peer entries=%d server spans=%d span errors=%d quote completions=%d", entries, after.Calls-before.Calls, after.Errors-before.Errors, quotes)
	t.Log(strings.TrimSpace(events.String()))
	fields := strings.Fields(events.String())
	if entries != 1 || quotes != 0 || after.Calls-before.Calls != 1 || after.Errors-before.Errors != 1 ||
		!strings.Contains(res.Body.String(), `"code":-32001`) || len(fields) != 12 || fields[5] == "-1" ||
		fields[6] != strconv.FormatInt(deadline, 10) || fields[7] != "-1" || fields[8] != "-1" ||
		fields[10] != "error" || fields[11] != "deadline" {
		t.Fatal("wrong pre-dispatch expiry signature")
	}
}

func TestTraceBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, mode, stage, result string
		status, attempts          int
	}{
		{"normal", "", "body", "eof", 200, 1},
		{"retry", "fail", "body", "eof", 503, 2},
		{"slowHeaders", "slow", "transport", "deadline", 504, 1},
		{"slowBody", "", "body", "deadline", 504, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, entries strings.Builder
			upstream := http.NewServeMux()
			peer(upstream, traceLog{"control-peer", &entries})
			// Only this synthetic test changes response timing, using loopback.
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.name == "slowBody" {
					_, _ = io.Copy(io.Discard, r.Body)
					w.WriteHeader(200)
					w.(http.Flusher).Flush()
					time.Sleep(350 * time.Millisecond)
					_, _ = io.WriteString(w, "late")
					return
				}
				upstream.ServeHTTP(w, r)
			}))
			defer server.Close()
			front := http.NewServeMux()
			gateway(front, server.Listener.Addr().String(), traceLog{"control", &calls})
			w := httptest.NewRecorder()
			front.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/q999/x?id=27&mode="+tc.mode, nil))
			server.Close() // Wait for canceled handlers before inspecting their records.
			t.Logf("gateway status=%d\n%s%s", w.Code, calls.String(), entries.String())
			attempts := strings.Split(strings.TrimSpace(calls.String()), "\n")
			if w.Code != tc.status || len(attempts) != tc.attempts {
				t.Fatal("status or attempts")
			}
			for i, row := range attempts {
				h := strings.Fields(row)
				if len(h) != 18 || h[0] != "H" || h[2] != "27" || len(h[3]) != 16 || h[4] != strconv.Itoa(i+1) ||
					h[7] == "-1" || h[9] == "-1" || h[15] != tc.stage || h[16] != tc.result {
					t.Fatal("transport evidence")
				}
				if tc.stage == "transport" {
					if h[12] != "-1" || h[13] != "0" {
						t.Fatal("unexpected headers")
					}
				} else if h[11] == "-1" || h[12] == "-1" || h[13] == "0" {
					t.Fatal("missing headers")
				}
				if tc.name != "slowBody" && !strings.Contains(entries.String(), "P control-peer 27 "+h[3]+" ") {
					t.Fatal("unmatched peer")
				}
			}
			if tc.name == "normal" {
				p := strings.Fields(entries.String())
				if p[5] == "-1" || p[7] == "-1" || p[8] == "-1" || p[10] != "ok" {
					t.Fatal("quote did not complete")
				}
			}
		})
	}
}
