package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hyperf/hf/queue"
	"github.com/hyperf/hf/queue/redisstream"
	"github.com/redis/go-redis/v9"
)

// Opt in on a separate, disposable instance only. The default user and its
// permissions are never changed. This diagnostic classifies the observed
// transport behavior. A passing probe is not a release verdict. For release
// scoring, "ack-before-cleanup-error" must be treated as a failed gate.
func TestStreamCleanupPermission(t *testing.T) {
	if os.Getenv("SOAK_TASK_ACL") != "1" {
		t.Skip("requires separate Redis from dependencies.sh")
	}
	p, err := open(t.Context(), os.Getenv("SOAK_RUN"), "permission")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.db.Close() })
	if err = p.claim(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name             string
		exclusive, allow bool
	}{
		{"shared", false, false}, {"exclusive", true, true}, {"denied", true, false}, {"retire", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			stream := p.prefix + tc.name
			client := limitedClient(t, p.db, stream, tc.allow)
			cfg := redisstream.Config{Client: client, Stream: stream, Group: "owner"}
			open := redisstream.New
			if tc.exclusive {
				open = redisstream.NewExclusive
			}
			if tc.name == "retire" {
				open = redisstream.NewExclusiveWithCleanup
			}
			driver, err := open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer driver.Close()
			msg, err := queue.NewMessage("probe", "tea", "mint")
			if err != nil {
				t.Fatal(err)
			}
			if err = driver.Publish(ctx, msg); err != nil {
				t.Fatal(err)
			}
			calls := 0
			consumeErr := driver.Consume(ctx, func(_ context.Context, m queue.Message) error {
				if m.ID != msg.ID || m.Name != msg.Name || string(m.Payload) != string(msg.Payload) {
					return errors.New("wrong message")
				}
				calls++
				if tc.name == "retire" {
					// Revoke only this disposable user's retirement permission,
					// after the driver has checked it and accepted the delivery.
					if e := p.db.Do(ctx, "ACL", "SETUSER", client.Options().Username, "-xgroup|delconsumer").Err(); e != nil {
						return e
					}
				}
				stop() // driver ACK is deliberately independent of the handler context
				return nil
			})
			pel, e := p.db.XPending(t.Context(), stream, "owner").Result()
			if e != nil {
				t.Fatal(e)
			}
			length, e := p.db.XLen(t.Context(), stream).Result()
			if e != nil {
				t.Fatal(e)
			}
			detail := strings.ReplaceAll(fmt.Sprint(consumeErr), client.Options().Username, "<test-user>")
			t.Logf("UTC=%s mode=%s calls=%d xlen=%d pending=%d consume=%s", time.Now().UTC().Format(time.RFC3339Nano), tc.name, calls, length, pel.Count, detail)
			if calls != 1 {
				t.Fatal("handler did not run exactly once")
			}
			if tc.name == "retire" {
				groups, e := p.db.XInfoGroups(t.Context(), stream).Result()
				if e != nil || len(groups) != 1 || groups[0].Consumers != 1 || length != 0 || pel.Count != 0 ||
					!errors.Is(consumeErr, context.Canceled) || workerExit(consumeErr) == nil || !strings.Contains(detail, "retire consumer") {
					t.Fatal("consumer retirement error or residual state missing")
				}
			} else if tc.exclusive && !tc.allow {
				cause := strings.ToLower(detail)
				if !strings.Contains(cause, "xdel") || (!strings.Contains(cause, "noperm") && !strings.Contains(cause, "acl")) || length != 1 {
					t.Fatal("missing proof of XDEL denial and retained stream entry")
				}
				switch pel.Count {
				case 0:
					t.Fatal("classification=ack-before-cleanup-error gate=failed")
				case 1:
					t.Log("classification=retained-pending-after-denial")
				default:
					t.Fatal("invalid pending count")
				}
			} else if !errors.Is(consumeErr, context.Canceled) || pel.Count != 0 || (tc.exclusive && length != 0) || (!tc.exclusive && length != 1) {
				t.Fatal("control failed")
			}
		})
	}
}

func limitedClient(t *testing.T, db *redis.Client, stream string, allow bool) *redis.Client {
	t.Helper()
	user, password := "soak-"+rand.Text(), rand.Text()
	if err := db.Do(t.Context(), "ACL", "GETUSER", user).Err(); !errors.Is(err, redis.Nil) {
		t.Fatal("require new user")
	}
	args := []any{"ACL", "SETUSER", user, "reset", "on", ">" + password, "~" + stream, "+xadd", "+xgroup|create", "+xreadgroup", "+xautoclaim", "+xpending", "+xclaim", "+xack", "+xinfo|groups", "+eval", "+evalsha"}
	if allow {
		args = append(args, "+xdel", "+xgroup|delconsumer")
	}
	if err := db.Do(t.Context(), args...).Err(); err != nil {
		t.Fatal("failed to install scoped test principal")
	}
	t.Cleanup(func() {
		ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		acl, err := db.Do(ctx, "ACL", "GETUSER", user).Result()
		hash := fmt.Sprintf("%x", sha256.Sum256([]byte(password)))
		if err != nil || !strings.Contains(fmt.Sprint(acl), hash) || !strings.Contains(fmt.Sprint(acl), "~"+stream) {
			t.Fatal("unverified ACL owner, refusing cleanup")
		}
		if count, err := db.Do(ctx, "ACL", "DELUSER", user).Int(); err != nil || count != 1 {
			t.Fatal("ACL cleanup failed")
		}
	})
	client := redis.NewClient(&redis.Options{Network: "unix", Addr: db.Options().Addr, Username: user, Password: password, MaxRetries: -1, ContextTimeoutEnabled: true})
	t.Cleanup(func() { client.Close() })
	return client
}
