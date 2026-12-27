package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestBench measures the real image, started by "test/run.sh bench". It has no pass or fail threshold.
func TestBench(t *testing.T) {
	if os.Getenv("RELAY_BENCH") == "" {
		t.Skip("run it with test/run.sh bench")
	}
	const dir = "../.run/bench/"
	var sources []*testSource
	var list []map[string]string
	for range 9 { // as many as there are publishers
		s := newSource(t)
		s.createTopic("message.timestamp.type", "LogAppendTime")
		dsn, err := os.ReadFile(s.dsnFile())
		check(t, err)
		check(t, os.WriteFile(dir+s.Name, dsn, 0o600))
		sources = append(sources, s)
		list = append(list, map[string]string{"name": s.Name, "dsn_file": "/run/secrets/" + s.Name, "topic": s.Topic})
	}
	config, err := json.Marshal(list)
	check(t, err)
	check(t, os.WriteFile(dir+"sources.json", config, 0o600))
	check(t, os.WriteFile(dir+"kafka", []byte(os.Getenv("TEST_KAFKA_PASSWORD")), 0o600))
	check(t, os.WriteFile(dir+"ready", nil, 0o600))
	r := &relay{t: t, addr: "relay:8080"}
	for _, s := range sources {
		waitFor(t, "the relay container", 60*time.Second, func() bool { return r.active(s) })
	}

	sample := func() (rss, relayCPU, pgCPU float64) {
		b, err := os.ReadFile(dir + "sample")
		check(t, err)
		_, err = fmt.Sscan(string(b), &rss, &relayCPU, &pgCPU)
		check(t, err)
		return rss / 1024, relayCPU / 1e6, pgCPU / 1e6
	}
	// during reports time, peak memory and CPU while work runs.
	during := func(name string, work func()) {
		done := make(chan struct{})
		peak := make(chan float64)
		go func() {
			var top float64
			for {
				rss, _, _ := sample()
				top = max(top, rss)
				select {
				case <-done:
					peak <- top
					return
				case <-time.After(200 * time.Millisecond):
				}
			}
		}()
		_, relay0, pg0 := sample()
		start := time.Now()
		work()
		took := time.Since(start)
		time.Sleep(600 * time.Millisecond)
		_, relay1, pg1 := sample()
		close(done)
		t.Logf("%-52s %6.2f s, relay: peak RSS %.0f MiB, %.2f CPU s; PostgreSQL %.2f CPU s", name, took.Seconds(), <-peak, relay1-relay0, pg1-pg0)
	}
	drain := func(name string, rows, aggregates, bytes int, targets ...*testSource) {
		var txs []pgx.Tx
		for _, s := range targets { // everything becomes visible at once
			tx, err := s.admin.Begin(t.Context())
			check(t, err)
			_, err = tx.Exec(t.Context(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
				SELECT gen_random_uuid(), $1, 'agg-' || a, v, jsonb_build_object('n', a, 'v', repeat('x', $4::int))
				FROM generate_series(1, $2::int / $3::int) v, generate_series(1, $3::int) a ORDER BY v, a`, s.Name+".x", rows, aggregates, bytes)
			check(t, err)
			txs = append(txs, tx)
		}
		var took time.Duration
		during(name, func() {
			start := time.Now()
			for _, tx := range txs {
				check(t, tx.Commit(t.Context()))
			}
			for _, s := range targets {
				s.waitDrained(10 * time.Minute)
			}
			took = time.Since(start)
		})
		t.Logf("%-52s %.0f rows/s", "", float64(rows*len(targets))/took.Seconds())
	}
	latency := func(name string, s *testSource, rate int, length time.Duration) {
		before := len(s.messages())
		rng := rand.New(rand.NewSource(seed))
		commits := map[string]time.Time{}
		during(name, func() {
			tick := time.NewTicker(time.Second / time.Duration(rate))
			defer tick.Stop()
			for end := time.Now().Add(length); time.Now().Before(end); <-tick.C {
				time.Sleep(time.Duration(rng.Intn(20)) * time.Millisecond) // do not run in step with the poll
				tx, err := s.app.Begin(t.Context())
				check(t, err)
				id := fmt.Sprintf("00000000-0000-4000-8000-%012x", rng.Int63n(1<<48))
				_, err = tx.Exec(t.Context(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload) VALUES ($1::text::uuid, $2, $1::text, 1, '{"a": 1}')`, id, s.Name+".x")
				check(t, err)
				commits[id] = time.Now() // just before COMMIT, so the result is slightly too high, never too low
				check(t, tx.Commit(t.Context()))
			}
		})
		time.Sleep(2 * time.Second)
		var ms []float64
		c := adminClient(t, kgo.ConsumeTopics(s.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
		defer c.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		for n := 0; n < before+len(commits); {
			c.PollFetches(ctx).EachRecord(func(r *kgo.Record) {
				n++
				if at, ok := commits[string(r.Key)]; ok {
					ms = append(ms, float64(r.Timestamp.Sub(at).Microseconds())/1000)
				}
			})
			check(t, ctx.Err())
		}
		slices.Sort(ms)
		at := func(q float64) float64 { return ms[int(q*float64(len(ms)-1))] }
		t.Logf("%-52s commit to Kafka: %d events, p50 %.0f ms, p95 %.0f ms, max %.0f ms", "", len(ms), at(0.5), at(0.95), at(1))
	}

	time.Sleep(3 * time.Second)
	during("idle, 9 sources, 30 s", func() { time.Sleep(30 * time.Second) })
	latency("20 events/s for 60 s, 1 source", sources[0], 20, 60*time.Second)
	drain("100,000 rows, 500 B, 10,000 aggregates", 100_000, 10_000, 500, sources[1])
	drain("100,000 rows, 500 B, 100 aggregates", 100_000, 100, 500, sources[2])
	drain("10,000 rows, 500 B, 1 aggregate (worst case)", 10_000, 1, 500, sources[3])
	drain("9 x 20,000 rows, 500 B, 2,000 aggregates", 20_000, 2_000, 500, sources...)
	drain("9 x 100 rows, 900 kB, 100 aggregates", 100, 100, 900_000, sources...)

	// A transaction left open keeps PostgreSQL from cleaning the index entries of published rows.
	hold, err := pgx.Connect(t.Context(), adminURL(sources[4].Name+"_db"))
	check(t, err)
	defer hold.Close(context.Background())
	_, err = hold.Exec(t.Context(), "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM pg_class LIMIT 1")
	check(t, err)
	drain("100,000 rows with a transaction open elsewhere", 100_000, 10_000, 500, sources[4])
	latency("20 events/s for 20 s, transaction still open", sources[4], 20, 20*time.Second)
	_, err = hold.Exec(t.Context(), "ROLLBACK")
	check(t, err)

	s := sources[5]
	s.exec(`INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
		SELECT gen_random_uuid(), 'wrong.x', 'stuck', n, $1 FROM generate_series(1, 100000) n`, `{"v": "`+strings.Repeat("x", 500)+`"}`)
	time.Sleep(20 * time.Second)
	latency("20 events/s for 20 s, 100,000 blocked rows", s, 20, 20*time.Second)
	during("idle again, 30 s, one source with blocked rows", func() { time.Sleep(30 * time.Second) })
}
