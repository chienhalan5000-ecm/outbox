package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

const (
	lockKey          = 0x65636d2d72656c61 // "ecm-rela"; advisory locks are separate in each database
	pollInterval     = 100 * time.Millisecond
	maxPollInterval  = time.Second
	heartbeat        = time.Second
	lockIdleTimeout  = "15s" // PostgreSQL ends a lock session that is silent for this long
	queryTimeout     = 30 * time.Second
	maintainInterval = time.Hour
	stopGrace        = 8 * time.Second // Docker sends SIGKILL after 10
	minRows          = 50              // batch size at first and when little is waiting
	maxRows          = 1000
	maxReadBytes     = 1 << 20   // stop reading a batch here, to bound memory
	maxPayloadBytes  = 1_000_000 // the Kafka client refuses more; such a payload is not even read
	maxBackoff       = 30 * time.Second
	maxBlockedPause  = 5 * time.Minute
)

// source is one service database, its topic, and what /metrics shows about them.
type source struct {
	Name    string `json:"name"`
	DSNFile string `json:"dsn_file"`
	Topic   string `json:"topic"`

	mu        sync.Mutex
	active    bool
	published int64
	blocked   int
	oldest    float64 // age of the oldest unpublished row in seconds
}

func (s *source) set(change func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	change()
}

func writeMetrics(w io.Writer, sources []*source) {
	for _, m := range []struct {
		name, kind string
		value      func(*source) float64
		activeOnly bool // a relay without the lock does not know the value
	}{
		{"source_active", "gauge", func(s *source) float64 {
			if s.active {
				return 1
			}
			return 0
		}, false},
		{"published_total", "counter", func(s *source) float64 { return float64(s.published) }, false},
		{"blocked_aggregates", "gauge", func(s *source) float64 { return float64(s.blocked) }, true},
		{"oldest_unpublished_age_seconds", "gauge", func(s *source) float64 { return s.oldest }, true},
	} {
		fmt.Fprintf(w, "# TYPE ecm_relay_%s %s\n", m.name, m.kind)
		for _, s := range sources {
			s.set(func() {
				if s.active || !m.activeOnly {
					fmt.Fprintf(w, "ecm_relay_%s{source=%q} %s\n", m.name, s.Name, strconv.FormatFloat(m.value(s), 'f', -1, 64))
				}
			})
		}
	}
}

// run keeps the source going until stop. Errors stay inside: they never reach another source.
func (s *source) run(stop context.Context, cfg *config) {
	log := slog.With("source", s.Name)
	fails := 0
	for stop.Err() == nil {
		start := time.Now()
		err := s.session(stop, cfg, log)
		if err == nil {
			return
		}
		if time.Since(start) > time.Minute {
			fails = 0
		}
		fails++
		pause := backoff(fails, maxBackoff)
		log.Error("source failed, will retry", "error", err.Error(), "retry_in", pause.String())
		sleep(stop, pause)
	}
}

// session takes the lock and publishes until stop (returns nil) or until something breaks.
func (s *source) session(stop context.Context, cfg *config, log *slog.Logger) error {
	lock, err := s.connect(stop, map[string]string{"idle_session_timeout": lockIdleTimeout})
	if err != nil {
		return err
	}
	defer closeConn(lock)
	log.Info("waiting for the lock")
	// Polling, because a blocked pg_advisory_lock would hold a snapshot and stop vacuum in the whole database.
	for held := false; !held; {
		if err := lock.QueryRow(stop, "SELECT pg_try_advisory_lock($1)", int64(lockKey)).Scan(&held); err != nil {
			return ignoreStop(stop, err)
		}
		if !held && !sleep(stop, heartbeat) {
			return nil
		}
	}

	// ctx ends when the lock session is lost, or some seconds after stop so that the current batch can finish.
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(stop))
	defer context.AfterFunc(stop, func() {
		time.AfterFunc(stopGrace, func() { cancel(errors.New("shutdown took too long")) })
	})()
	var beat sync.WaitGroup
	beat.Go(func() { cancel(s.watchLock(ctx, lock)) })
	defer beat.Wait()
	defer cancel(nil)

	work, err := s.connect(ctx, nil)
	if err != nil {
		return err
	}
	defer closeConn(work)
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.brokers...),
		kgo.SASL(scram.Auth{User: cfg.username, Pass: cfg.password}.AsSha512Mechanism()),
		kgo.ClientID("ecm-relay-"+s.Name),
		kgo.RequiredAcks(kgo.AllISRAcks()),                // idempotence is on by default and needs this
		kgo.ProducerBatchCompression(kgo.NoCompression()), // not every client reads the default, snappy
		kgo.WithLogger(kafkaLog{log}),
	)
	if err != nil {
		return err
	}
	defer kafka.Close()
	// The client does not give up a batch it may have sent, not even when ctx ends. Closing it does.
	defer context.AfterFunc(ctx, kafka.Close)()

	log.Info("lock taken, publishing")
	s.set(func() { s.active = true })
	defer s.set(func() { s.active = false })
	p := &publisher{source: s, db: work, kafka: kafka, log: log, blocked: map[string]*block{}, limit: minRows}
	err = p.loop(ctx, stop)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (s *source) connect(ctx context.Context, params map[string]string) (*pgx.Conn, error) {
	dsn, err := os.ReadFile(s.DSNFile)
	if err != nil {
		return nil, err
	}
	cfg, err := pgx.ParseConfig(strings.TrimSpace(string(dsn)))
	if err != nil {
		return nil, fmt.Errorf("%s is not a valid connection string", s.DSNFile) // err could quote the password
	}
	cfg.ConnectTimeout = 5 * time.Second
	cfg.RuntimeParams["application_name"] = "ecm-relay"
	for k, v := range params {
		cfg.RuntimeParams[k] = v
	}
	return pgx.ConnectConfig(ctx, cfg)
}

// watchLock returns when the session that holds the lock is gone. In between it measures the oldest waiting row,
// here and not in the publisher, so that the age keeps growing while a send hangs.
func (s *source) watchLock(ctx context.Context, lock *pgx.Conn) error {
	for {
		wait, cancel := context.WithTimeout(ctx, heartbeat)
		err := lock.PgConn().WaitForNotification(wait) // returns at once when the server closes the session
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil && !pgconn.Timeout(err) {
			return fmt.Errorf("lock session lost: %w", err)
		}
		query, cancel := context.WithTimeout(ctx, 5*time.Second)
		var age float64
		err = lock.QueryRow(query, `SELECT greatest(0, extract(epoch FROM clock_timestamp() - created_at))::float8
			FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 1`).Scan(&age)
		cancel()
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("lock session lost: %w", err)
		}
		s.set(func() { s.oldest = age })
	}
}

type row struct {
	id        int64
	createdAt time.Time
	eventID   string
	aggregate string
	record    *kgo.Record
	tooLarge  bool
}

// block remembers a row that can never be sent as it is. Later rows of its aggregate wait behind it.
type block struct {
	fails int
	until time.Time
}

type publisher struct {
	source  *source
	db      *pgx.Conn
	kafka   *kgo.Client
	log     *slog.Logger
	blocked map[string]*block // by aggregate
	limit   int
	readFor time.Duration // how long the last read took
}

func (p *publisher) loop(ctx, stop context.Context) error {
	var maintained time.Time
	fails := 0
	for stop.Err() == nil && ctx.Err() == nil {
		if time.Since(maintained) > maintainInterval {
			p.maintain(ctx)
			maintained = time.Now()
		}
		progress, sendErr, err := p.batch(ctx, stop)
		if err != nil || ctx.Err() != nil {
			return err
		}
		// A read is slow when many blocked rows, or index entries that vacuum may not clean yet, have to be skipped.
		// Waiting ten times as long keeps the load on PostgreSQL low. The limit keeps the delay of new rows small.
		pause := min(max(pollInterval, 10*p.readFor), maxPollInterval)
		if sendErr != nil {
			fails++
			pause = backoff(fails, maxBackoff)
			p.log.Error("Kafka did not accept the batch, will retry", "error", sendErr.Error(), "retry_in", pause.String())
		} else if fails = 0; progress {
			continue
		}
		select {
		case <-ctx.Done():
		case <-stop.Done():
		case <-time.After(pause):
		}
	}
	return nil
}

// batch reads, sends and marks once. progress asks for the next batch without a pause: rows were sent, or the batch
// was full of rows that are blocked from now on. sendErr is a problem of Kafka or the topic, not of a row; err is a
// problem of the database.
func (p *publisher) batch(ctx, stop context.Context) (progress bool, sendErr, err error) {
	rows, more, err := p.read(ctx)
	if err != nil {
		return false, nil, err
	}
	if !more {
		p.forgetSettled(rows)
	}
	// One row per aggregate at a time: the next one goes out only after Kafka confirmed the one before. So a rejected
	// row can never be overtaken, whatever the client does with its batches.
	var done []row
	stuck := map[string]bool{}
	for len(rows) > 0 && sendErr == nil && stop.Err() == nil {
		var wave, rest []row
		inWave := map[string]bool{}
		for _, r := range rows {
			if stuck[r.aggregate] {
				continue
			}
			if inWave[r.aggregate] {
				rest = append(rest, r)
				continue
			}
			inWave[r.aggregate] = true
			wave = append(wave, r)
		}
		var ok []row
		ok, sendErr = p.sendWave(ctx, wave, stuck)
		done = append(done, ok...)
		rows = rest
	}
	return more || len(done) > 0, sendErr, p.mark(ctx, done)
}

// sendWave sends rows of different aggregates. Kafka rejects a whole batch for one bad row, so the rows of a rejected
// batch, and rows that failed before, go out alone.
func (p *publisher) sendWave(ctx context.Context, wave []row, stuck map[string]bool) (ok []row, err error) {
	var group, alone []row
	for _, r := range wave {
		if reason := p.refuse(r); reason != nil {
			p.block(r, reason)
			stuck[r.aggregate] = true
		} else if p.blocked[r.aggregate] != nil {
			alone = append(alone, r)
		} else {
			group = append(group, r)
		}
	}
	records := make([]*kgo.Record, len(group))
	byRecord := make(map[*kgo.Record]row, len(group))
	for i, r := range group {
		records[i], byRecord[r.record] = r.record, r
	}
	for _, result := range p.kafka.ProduceSync(ctx, records...) {
		switch r := byRecord[result.Record]; {
		case result.Err == nil:
			ok = append(ok, r)
		case isRowFault(result.Err):
			alone = append(alone, r)
		default:
			err = result.Err
		}
	}
	for _, r := range alone {
		if err != nil {
			break
		}
		switch sendErr := p.kafka.ProduceSync(ctx, r.record).FirstErr(); {
		case sendErr == nil:
			ok = append(ok, r)
			if p.blocked[r.aggregate] != nil {
				delete(p.blocked, r.aggregate)
				p.log.Info("aggregate is no longer blocked", "aggregate_id", r.aggregate, "outbox_id", r.id)
			}
		case isRowFault(sendErr):
			p.block(r, sendErr)
			stuck[r.aggregate] = true
		default:
			err = sendErr
		}
	}
	p.source.set(func() { p.source.blocked = len(p.blocked) })
	return ok, err
}

func (p *publisher) refuse(r row) error {
	if !strings.HasPrefix(recordType(r.record), p.source.Name+".") {
		return fmt.Errorf("type must start with %q", p.source.Name+".")
	}
	if r.tooLarge {
		return fmt.Errorf("payload is larger than %d bytes", maxPayloadBytes)
	}
	return nil
}

// isRowFault tells errors that sending the same row again cannot fix from everything else.
func isRowFault(err error) bool {
	return errors.Is(err, kerr.MessageTooLarge) || errors.Is(err, kerr.RecordListTooLarge) ||
		errors.Is(err, kerr.InvalidRecord) || errors.Is(err, kerr.InvalidTimestamp)
}

func (p *publisher) block(r row, reason error) {
	b := p.blocked[r.aggregate]
	if b == nil {
		b = &block{}
		p.blocked[r.aggregate] = b
	}
	b.fails++
	pause := backoff(b.fails, maxBlockedPause)
	b.until = time.Now().Add(pause)
	p.log.Error("aggregate is blocked by a row that cannot be sent", "outbox_id", r.id, "event_id", r.eventID,
		"aggregate_id", r.aggregate, "error", reason.Error(), "retry_in", pause.String())
}

// forgetSettled drops blocks whose rows an operator has removed or marked. rows is everything that is waiting, except
// aggregates still in their pause.
func (p *publisher) forgetSettled(rows []row) {
	waiting := map[string]bool{}
	for _, r := range rows {
		waiting[r.aggregate] = true
	}
	for aggregate, b := range p.blocked {
		if !waiting[aggregate] && time.Now().After(b.until) {
			delete(p.blocked, aggregate)
		}
	}
	p.source.set(func() { p.source.blocked = len(p.blocked) })
}

// read returns the oldest unpublished rows, without aggregates that are in their pause. more means there may be others.
func (p *publisher) read(ctx context.Context) (rows []row, more bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	paused := []string{}
	for aggregate, b := range p.blocked {
		if time.Now().Before(b.until) {
			paused = append(paused, aggregate)
		}
	}
	// By id, not by created_at: created_at is when the transaction began, which can be before it got the aggregate.
	start := time.Now()
	defer func() { p.readFor = time.Since(start) }()
	res, err := p.db.Query(ctx, `SELECT id, created_at, event_id::text, type, aggregate_id, version, traceparent,
			CASE WHEN octet_length(payload::text) <= $3 THEN payload::text END
		FROM outbox WHERE published_at IS NULL AND aggregate_id <> ALL ($1::text[]) ORDER BY id LIMIT $2`,
		paused, p.limit, maxPayloadBytes)
	if err != nil {
		return nil, false, err
	}
	defer res.Close()
	size := 0
	for size < maxReadBytes && res.Next() {
		var r row
		var typ string
		var version int64
		var traceparent *string
		var payload []byte
		if err := res.Scan(&r.id, &r.createdAt, &r.eventID, &typ, &r.aggregate, &version, &traceparent, &payload); err != nil {
			return nil, false, err
		}
		r.tooLarge = payload == nil
		r.record = &kgo.Record{Topic: p.source.Topic, Key: []byte(r.aggregate), Value: payload, Headers: []kgo.RecordHeader{
			{Key: "type", Value: []byte(typ)},
			{Key: "event_id", Value: []byte(r.eventID)},
			{Key: "version", Value: strconv.AppendInt(nil, version, 10)},
		}}
		if traceparent != nil {
			r.record.Headers = append(r.record.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(*traceparent)})
		}
		rows = append(rows, r)
		size += len(payload)
	}
	res.Close()
	more = len(rows) == p.limit || size >= maxReadBytes
	// The server sends the whole result even if we stop reading, so grow slowly and ask for less when payloads are big.
	switch {
	case size >= maxReadBytes:
		p.limit = len(rows)
	case more:
		p.limit = min(maxRows, p.limit*2)
	default:
		p.limit = minRows
	}
	return rows, more, res.Err()
}

func recordType(r *kgo.Record) string { return string(r.Headers[0].Value) }

func (p *publisher) mark(ctx context.Context, rows []row) error {
	if len(rows) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	ids := make([]int64, len(rows))
	from, to := rows[0].createdAt, rows[0].createdAt // so that PostgreSQL looks only at the partitions involved
	for i, r := range rows {
		ids[i] = r.id
		if r.createdAt.Before(from) {
			from = r.createdAt
		}
		if r.createdAt.After(to) {
			to = r.createdAt
		}
	}
	_, err := p.db.Exec(ctx, `UPDATE outbox SET published_at = clock_timestamp()
		WHERE id = ANY ($1) AND created_at BETWEEN $2 AND $3 AND published_at IS NULL`, ids, from, to)
	if err == nil {
		p.source.set(func() { p.source.published += int64(len(rows)) })
	}
	return err
}

// maintain creates and drops partitions. A failure is only logged: the default partition keeps inserts working.
func (p *publisher) maintain(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	rows, err := p.db.Query(ctx, "SELECT action, partition_name FROM outbox_maintain()")
	if err == nil {
		var action, partition string
		_, err = pgx.ForEachRow(rows, []any{&action, &partition}, func() error {
			p.log.Info("partition maintenance", "action", action, "partition", partition)
			return nil
		})
	}
	if err != nil {
		p.log.Error("partition maintenance failed", "error", err.Error())
	}
}

// kafkaLog passes warnings of the Kafka client on. They name brokers and topics, never record contents.
type kafkaLog struct{ log *slog.Logger }

func (kafkaLog) Level() kgo.LogLevel { return kgo.LogLevelWarn }
func (l kafkaLog) Log(_ kgo.LogLevel, msg string, keyvals ...any) {
	l.log.Warn("kafka client: "+msg, keyvals...)
}

// backoff doubles from about 1 second up to limit, with jitter.
func backoff(fails int, limit time.Duration) time.Duration {
	d := min(limit, time.Second<<min(fails-1, 20))
	return d/2 + rand.N(d/2)
}

// sleep returns false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func ignoreStop(stop context.Context, err error) error {
	if stop.Err() != nil {
		return nil
	}
	return err
}

func closeConn(c *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c.Close(ctx)
}
