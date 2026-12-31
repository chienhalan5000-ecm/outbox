package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The tests drive the real binary, built with the race detector, against a real PostgreSQL and Kafka.
// Generated data uses this seed. Names of databases and topics use the start time so reruns do not collide.
const seed = 20261223

// canary is in every payload. It must never reach a log.
const canary = "canary-0901234567"

var (
	relayBin  string
	runID     = strconv.FormatInt(time.Now().Unix()%1e8, 36)
	sourceNo  int
	kafkaLink = &proxy{}
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "relay")
	must(err)
	relayBin = filepath.Join(dir, "relay")
	out, err := exec.Command("go", "build", "-race", "-o", relayBin, ".").CombinedOutput()
	if err != nil {
		fmt.Fprintf(os.Stderr, "build: %s\n", out)
		os.Exit(1)
	}
	must(kafkaLink.listen(":9094", os.Getenv("TEST_KAFKA_PROXIED")))
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// ---- one source: a database set up like the platform does it, and a topic ----

type testSource struct {
	t      testing.TB
	Name   string
	Topic  string
	admin  *pgxpool.Pool // superuser, for checks and faults
	app    *pgxpool.Pool // <svc>_app
	pass   string
	dsnDir string
}

func pgURL(user, pass, db string) string {
	return fmt.Sprintf("postgres://%s:%s@%s:5432/%s", user, pass, os.Getenv("TEST_PG_HOST"), db)
}

func adminURL(db string) string { return pgURL("postgres", os.Getenv("TEST_PG_PASSWORD"), db) }

func newSource(t testing.TB) *testSource {
	t.Helper()
	ctx := t.Context()
	sourceNo++
	s := &testSource{t: t, Name: fmt.Sprintf("rt%s%d", runID, sourceNo), pass: "pw" + runID + "x9f3", dsnDir: t.TempDir()}
	s.Topic = s.Name + ".events"

	root, err := pgx.Connect(ctx, adminURL("postgres"))
	check(t, err)
	defer root.Close(ctx)
	exec := func(c *pgx.Conn, sql string) {
		t.Helper()
		sql = strings.ReplaceAll(strings.ReplaceAll(sql, "SVC", s.Name), "<password>", s.pass)
		if _, err := c.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, role := range []string{"migrate", "app", "relay"} {
		exec(root, "CREATE ROLE SVC_"+role+" LOGIN PASSWORD '<password>'")
	}
	exec(root, "CREATE DATABASE SVC_db OWNER SVC_migrate")
	exec(root, "REVOKE CONNECT ON DATABASE SVC_db FROM PUBLIC")
	exec(root, "GRANT CONNECT ON DATABASE SVC_db TO SVC_app")

	mig := s.connect("migrate")
	defer mig.Close(ctx)
	// The worst case for the outbox: the service gives its app role everything by default.
	exec(mig, "ALTER DEFAULT PRIVILEGES GRANT ALL ON TABLES TO SVC_app")
	exec(mig, "CREATE TABLE customers (phone text)")
	exec(mig, "CREATE TABLE aggregates (id text PRIMARY KEY, version bigint NOT NULL)")
	s.migrate()

	s.admin, err = pgxpool.New(ctx, adminURL(s.Name+"_db"))
	check(t, err)
	s.app, err = pgxpool.New(ctx, pgURL(s.Name+"_app", s.pass, s.Name+"_db")+"?pool_max_conns=32")
	check(t, err)
	check(t, os.WriteFile(s.dsnFile(), []byte(pgURL(s.Name+"_relay", s.pass, s.Name+"_db")+"\n"), 0o600))

	t.Cleanup(func() {
		s.app.Close()
		s.admin.Close()
		ctx := context.Background()
		root, err := pgx.Connect(ctx, adminURL("postgres"))
		check(t, err)
		defer root.Close(ctx)
		for _, sql := range []string{"DROP DATABASE SVC_db WITH (FORCE)", "DROP ROLE SVC_migrate, SVC_app, SVC_relay"} {
			_, err := root.Exec(ctx, strings.ReplaceAll(sql, "SVC", s.Name))
			check(t, err)
		}
	})
	return s
}

// migrate runs the migrations of the package, the way a service does.
func (s *testSource) migrate() {
	s.t.Helper()
	cmd := exec.Command("sh", "../migrate.sh")
	cmd.Env = append(os.Environ(), "DATABASE_URL="+pgURL(s.Name+"_migrate", s.pass, s.Name+"_db")+"?sslmode=disable")
	if out, err := cmd.CombinedOutput(); err != nil {
		s.t.Fatalf("migrate.sh: %v\n%s", err, out)
	}
}

// dbmate runs one command on the list of the package. migrate.sh only goes up, so a step back needs this.
func (s *testSource) dbmate(command string) (string, error) {
	cmd := exec.Command("dbmate", "--no-dump-schema", "--migrations-table", "outbox_migrations", "--migrations-dir", "../migrations", command)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+pgURL(s.Name+"_migrate", s.pass, s.Name+"_db")+"?sslmode=disable")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (s *testSource) dsnFile() string { return filepath.Join(s.dsnDir, "dsn") }

func (s *testSource) connect(role string) *pgx.Conn {
	s.t.Helper()
	c, err := pgx.Connect(context.Background(), pgURL(s.Name+"_"+role, s.pass, s.Name+"_db"))
	check(s.t, err)
	return c
}

func (s *testSource) exec(sql string, args ...any) {
	s.t.Helper()
	_, err := s.admin.Exec(context.Background(), sql, args...)
	check(s.t, err)
}

func (s *testSource) count(sql string, args ...any) (n int) {
	s.t.Helper()
	check(s.t, s.admin.QueryRow(context.Background(), sql, args...).Scan(&n))
	return n
}

func (s *testSource) unpublished() int {
	s.t.Helper()
	return s.count("SELECT count(*) FROM outbox WHERE published_at IS NULL")
}

// event does what a service does: update the aggregate, then add the outbox row in the same transaction.
func (s *testSource) event(ctx context.Context, rng *rand.Rand, aggregate string) error {
	return pgx.BeginFunc(ctx, s.app, func(tx pgx.Tx) error {
		var version int64
		err := tx.QueryRow(ctx, `INSERT INTO aggregates VALUES ($1, 1)
			ON CONFLICT (id) DO UPDATE SET version = aggregates.version + 1 RETURNING version`, aggregate).Scan(&version)
		if err != nil {
			return err
		}
		if rng.Intn(4) == 0 {
			time.Sleep(time.Duration(rng.Intn(3000)) * time.Microsecond) // let other transactions overtake
		}
		_, err = tx.Exec(ctx, `INSERT INTO outbox (event_id, type, aggregate_id, version, payload, traceparent)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, $5)`,
			s.Name+".thing.changed", aggregate, version,
			fmt.Sprintf(`{"n":%d,"note":%q}`, rng.Int63(), canary),
			fmt.Sprintf("00-%016x%016x-%016x-01", rng.Uint64(), rng.Uint64(), rng.Uint64()))
		return err
	})
}

// write runs n events from several concurrent writers over a few aggregates.
func (s *testSource) write(writers, n, aggregates int) {
	s.t.Helper()
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(seed + int64(w)))
			for range n / writers {
				if err := s.event(context.Background(), rng, fmt.Sprintf("agg-%d", rng.Intn(aggregates))); err != nil {
					s.t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// insert adds rows for one aggregate with versions from..to in one statement.
func (s *testSource) insert(aggregate, typ string, from, to int) {
	s.t.Helper()
	_, err := s.app.Exec(context.Background(), `INSERT INTO outbox (event_id, type, aggregate_id, version, payload)
		SELECT gen_random_uuid(), $1, $2, v, jsonb_build_object('note', $5::text) FROM generate_series($3::int, $4::int) v`,
		typ, aggregate, from, to, canary)
	check(s.t, err)
}

// ---- Kafka ----

type message struct {
	key, value string
	headers    map[string]string
	version    int64
	partition  int32
}

func adminClient(t testing.TB, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	c, err := kgo.NewClient(append(opts, kgo.SeedBrokers(os.Getenv("TEST_KAFKA_ADMIN")))...)
	check(t, err)
	return c
}

func (s *testSource) createTopic(configs ...string) {
	s.t.Helper()
	c := adminClient(s.t)
	defer c.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	topic := kmsg.NewCreateTopicsRequestTopic()
	topic.Topic, topic.NumPartitions, topic.ReplicationFactor = s.Topic, 6, 1
	for i := 0; i < len(configs); i += 2 {
		cfg := kmsg.NewCreateTopicsRequestTopicConfig()
		cfg.Name, cfg.Value = configs[i], &configs[i+1]
		topic.Configs = append(topic.Configs, cfg)
	}
	req.Topics = append(req.Topics, topic)
	resp, err := req.RequestWith(s.t.Context(), c)
	check(s.t, err)
	check(s.t, kerr.ErrorForCode(resp.Topics[0].ErrorCode))
}

func (s *testSource) setTopicConfig(name, value string) {
	s.t.Helper()
	c := adminClient(s.t)
	defer c.Close()
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	res := kmsg.NewIncrementalAlterConfigsRequestResource()
	res.ResourceType, res.ResourceName = kmsg.ConfigResourceTypeTopic, s.Topic
	cfg := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	cfg.Name, cfg.Value = name, &value
	res.Configs = append(res.Configs, cfg)
	req.Resources = append(req.Resources, res)
	resp, err := req.RequestWith(s.t.Context(), c)
	check(s.t, err)
	check(s.t, kerr.ErrorForCode(resp.Resources[0].ErrorCode))
}

// messages returns everything in the topic, in log order inside each partition.
func (s *testSource) messages() []message {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := adminClient(s.t)
	defer c.Close()
	req := kmsg.NewPtrListOffsetsRequest()
	topic := kmsg.NewListOffsetsRequestTopic()
	topic.Topic = s.Topic
	for p := range int32(6) {
		part := kmsg.NewListOffsetsRequestTopicPartition()
		part.Partition, part.Timestamp = p, -1
		topic.Partitions = append(topic.Partitions, part)
	}
	req.Topics = append(req.Topics, topic)
	want := map[int32]int64{}
	for _, shard := range c.RequestSharded(ctx, req) {
		check(s.t, shard.Err)
		for _, p := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics[0].Partitions {
			check(s.t, kerr.ErrorForCode(p.ErrorCode))
			if p.Offset > 0 {
				want[p.Partition] = p.Offset
			}
		}
	}
	reader := adminClient(s.t, kgo.ConsumeTopics(s.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	defer reader.Close()
	var got []message
	for len(want) > 0 {
		fetches := reader.PollFetches(ctx)
		check(s.t, ctx.Err())
		fetches.EachRecord(func(r *kgo.Record) {
			m := message{key: string(r.Key), value: string(r.Value), partition: r.Partition, headers: map[string]string{}}
			for _, h := range r.Headers {
				m.headers[h.Key] = string(h.Value)
			}
			m.version, _ = strconv.ParseInt(m.headers["version"], 10, 64)
			got = append(got, m)
			if r.Offset+1 >= want[r.Partition] {
				delete(want, r.Partition)
			}
		})
	}
	return got
}

// verify proves the delivery promise against the table: every row is in the topic, nothing else is, and the
// first delivery of the events of one aggregate is in version order. It returns the number of duplicates.
func (s *testSource) verify() (duplicates int) {
	s.t.Helper()
	type row struct {
		aggregate string
		version   int64
	}
	rows := map[string]row{}
	res, err := s.admin.Query(context.Background(), "SELECT event_id::text, aggregate_id, version FROM outbox")
	check(s.t, err)
	var id string
	var r row
	_, err = pgx.ForEachRow(res, []any{&id, &r.aggregate, &r.version}, func() error { rows[id] = r; return nil })
	check(s.t, err)

	seen := map[string]string{}
	last := map[string]int64{}
	partition := map[string]int32{}
	for _, m := range s.messages() {
		id := m.headers["event_id"]
		want, ok := rows[id]
		if !ok || want.aggregate != m.key || want.version != m.version {
			s.t.Fatalf("message %s key=%s version=%d does not match its row %+v", id, m.key, m.version, want)
		}
		if p, ok := partition[m.key]; ok && p != m.partition {
			s.t.Fatalf("aggregate %s is in partitions %d and %d", m.key, p, m.partition)
		}
		partition[m.key] = m.partition
		if value, dup := seen[id]; dup {
			if value != m.value {
				s.t.Fatalf("duplicate of %s has another payload", id)
			}
			duplicates++
			continue
		}
		seen[id] = m.value
		if m.version != last[m.key]+1 {
			s.t.Fatalf("aggregate %s: version %d came after %d", m.key, m.version, last[m.key])
		}
		last[m.key] = m.version
	}
	if len(seen) != len(rows) {
		s.t.Fatalf("%d of %d events are in the topic", len(seen), len(rows))
	}
	return duplicates
}

// keys counts messages per key.
func (s *testSource) keys() map[string]int {
	s.t.Helper()
	n := map[string]int{}
	for _, m := range s.messages() {
		n[m.key]++
	}
	return n
}

// ---- the relay process ----

type relay struct {
	t    testing.TB
	cmd  *exec.Cmd
	addr string
	done chan struct{}
	mu   sync.Mutex
	log  bytes.Buffer
}

var relayNo int

func startRelay(t testing.TB, sources ...*testSource) *relay {
	t.Helper()
	type entry struct {
		Name    string `json:"name"`
		DSNFile string `json:"dsn_file"`
		Topic   string `json:"topic"`
	}
	var list []entry
	for _, s := range sources {
		list = append(list, entry{s.Name, s.dsnFile(), s.Topic})
	}
	config, err := json.Marshal(list)
	check(t, err)
	dir := t.TempDir()
	check(t, os.WriteFile(filepath.Join(dir, "sources.json"), config, 0o600))
	check(t, os.WriteFile(filepath.Join(dir, "kafka"), []byte(os.Getenv("TEST_KAFKA_PASSWORD")+"\n"), 0o600))

	relayNo++
	r := &relay{t: t, addr: fmt.Sprintf("127.0.0.1:%d", 18000+relayNo%1000), done: make(chan struct{})}
	r.cmd = exec.Command(relayBin)
	r.cmd.Env = []string{
		"RELAY_SOURCES_FILE=" + filepath.Join(dir, "sources.json"),
		"KAFKA_BROKERS=go:9094",
		"KAFKA_USERNAME=relay",
		"KAFKA_PASSWORD_FILE=" + filepath.Join(dir, "kafka"),
		"HTTP_ADDR=" + r.addr,
		"GORACE=halt_on_error=1 exitcode=66",
	}
	pipe, err := r.cmd.StderrPipe()
	check(t, err)
	r.cmd.Stdout = r.cmd.Stderr
	check(t, r.cmd.Start())
	go func() {
		lines := bufio.NewReader(pipe)
		for {
			line, err := lines.ReadString('\n')
			r.mu.Lock()
			r.log.WriteString(line)
			r.mu.Unlock()
			if err != nil {
				break
			}
		}
		r.cmd.Wait()
		close(r.done)
	}()
	t.Cleanup(func() {
		r.kill()
		log := r.logs()
		for _, secret := range []string{canary, os.Getenv("TEST_KAFKA_PASSWORD"), "x9f3"} {
			if strings.Contains(log, secret) {
				t.Errorf("the log contains %q", secret)
			}
		}
		if strings.Contains(log, "DATA RACE") {
			t.Errorf("race detected")
		}
		if t.Failed() {
			if len(log) > 6000 {
				log = log[:3000] + "\n...\n" + log[len(log)-3000:]
			}
			t.Logf("relay %s log:\n%s", r.addr, log)
		}
	})
	return r
}

func (r *relay) logs() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.log.String()
}

// kill is SIGKILL: no cleanup code runs.
func (r *relay) kill() {
	r.cmd.Process.Kill()
	<-r.done
}

// stop is a normal shutdown and must succeed.
func (r *relay) stop() {
	r.t.Helper()
	r.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-r.done:
	case <-time.After(12 * time.Second):
		r.t.Fatal("relay did not stop within 12s of SIGTERM")
	}
	if code := r.cmd.ProcessState.ExitCode(); code != 0 {
		r.t.Fatalf("relay exit code %d", code)
	}
}

// metric reads one value from /metrics; ok is false when the relay does not report it.
func (r *relay) metric(name string, s *testSource) (value float64, ok bool) {
	resp, err := http.Get("http://" + r.addr + "/metrics")
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	m := regexp.MustCompile(`(?m)^` + name + `\{source="` + s.Name + `"\} (\S+)$`).FindSubmatch(body)
	if m == nil {
		return 0, false
	}
	value, err = strconv.ParseFloat(string(m[1]), 64)
	return value, err == nil
}

func (r *relay) active(s *testSource) bool {
	v, ok := r.metric("ecm_relay_source_active", s)
	return ok && v == 1
}

func waitFor(t testing.TB, what string, limit time.Duration, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > limit {
			t.Fatalf("timeout after %s: %s", limit, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(start)
}

func (s *testSource) waitDrained(limit time.Duration) {
	s.t.Helper()
	waitFor(s.t, "all rows published", limit, func() bool { return s.unpublished() == 0 })
}

// ---- a TCP proxy between relay and Kafka ----

type proxy struct {
	mu       sync.Mutex
	target   string
	down     bool
	muteAcks bool // requests reach Kafka, responses are dropped
	conns    map[net.Conn]bool
}

func (p *proxy) listen(addr, target string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	p.target, p.conns = target, map[net.Conn]bool{}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return nil
}

func (p *proxy) serve(client net.Conn) {
	defer client.Close()
	p.mu.Lock()
	down := p.down
	p.mu.Unlock()
	if down {
		return
	}
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	p.conns[client], p.conns[server] = true, true
	p.mu.Unlock()
	go func() {
		io.Copy(server, client)
		server.Close()
	}()
	buf := make([]byte, 64<<10)
	for {
		n, err := server.Read(buf)
		p.mu.Lock()
		mute := p.muteAcks
		p.mu.Unlock()
		if n > 0 && !mute {
			client.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, server)
	p.mu.Unlock()
}

func (p *proxy) set(down, muteAcks bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down, p.muteAcks = down, muteAcks
	if !muteAcks { // leaving any state drops the old connections, like a broker restart
		for c := range p.conns {
			c.Close()
		}
	}
}
