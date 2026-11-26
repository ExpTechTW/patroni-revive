package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakePatroni serves /patroni, /cluster, /reinitialize for the local member
// and /leader/patroni for the leader's API.
type fakePatroni struct {
	mu       sync.Mutex
	local    Status
	members  []Member
	pause    bool
	leader   Status
	reinits  int
	authFail int
	srv      *httptest.Server
	pg       net.Listener // stands in for the leader's PostgreSQL port
}

func newFake(t *testing.T) *fakePatroni {
	t.Helper()
	f := &fakePatroni{}
	pg, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := pg.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	f.pg = pg
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(func() { f.srv.Close(); pg.Close() })

	f.local.State, f.local.Role, f.local.ReplicationState = "running", "replica", "streaming"
	f.local.Patroni.Name, f.local.Patroni.Scope = "node2", "pg-cluster"
	f.leader.State, f.leader.Role = "running", "primary"
	host, port, _ := net.SplitHostPort(pg.Addr().String())
	p := 0
	for _, ch := range port {
		p = p*10 + int(ch-'0')
	}
	f.members = []Member{
		{Name: "node1", Role: "leader", State: "running", Host: host, Port: p, APIURL: f.srv.URL + "/leader/patroni"},
		{Name: "node2", Role: "replica", State: "streaming"},
	}
	return f
}

func (f *fakePatroni) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/patroni":
		s := f.local
		s.Pause = f.pause
		json.NewEncoder(w).Encode(s)
	case r.Method == http.MethodGet && r.URL.Path == "/cluster":
		json.NewEncoder(w).Encode(Cluster{Members: f.members, Pause: f.pause})
	case r.Method == http.MethodGet && r.URL.Path == "/leader/patroni":
		json.NewEncoder(w).Encode(f.leader)
	case r.Method == http.MethodPost && r.URL.Path == "/reinitialize":
		u, p, ok := r.BasicAuth()
		if !ok || u != "patroni" || p != "secret" {
			f.authFail++
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.reinits++
		f.local.State = "creating replica"
		io.WriteString(w, "reinitialize started")
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakePatroni) set(fn func(f *fakePatroni)) { f.mu.Lock(); fn(f); f.mu.Unlock() }
func (f *fakePatroni) count() int                  { f.mu.Lock(); defer f.mu.Unlock(); return f.reinits }

type recorder struct {
	mu   sync.Mutex
	msgs []string
}

func (r *recorder) Notify(_ context.Context, m string) error {
	r.mu.Lock()
	r.msgs = append(r.msgs, m)
	r.mu.Unlock()
	return nil
}
func (r *recorder) all() string { r.mu.Lock(); defer r.mu.Unlock(); return strings.Join(r.msgs, "\n") }

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }

func setup(t *testing.T, cfg Config) (*fakePatroni, *Watcher, *recorder, *clock) {
	f := newFake(t)
	rec := &recorder{}
	c := &clock{t: time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)}
	hist, _ := loadHistory("")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := newWatcher(cfg, newPatroni(f.srv.URL, "patroni", "secret"), rec, hist, log)
	w.now = c.now
	return f, w, rec, c
}

var defaults = Config{Interval: 15 * time.Second, Grace: 10 * time.Minute, MinInterval: time.Hour, MaxPerDay: 3, RecoveryTimeout: 30 * time.Minute}

func stuck(f *fakePatroni) {
	f.local.State, f.local.ReplicationState = "running", "in archive recovery"
}

func TestHealthyReplicaIsLeftAlone(t *testing.T) {
	f, w, rec, c := setup(t, defaults)
	for i := 0; i < 100; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 || rec.all() != "" {
		t.Fatalf("reinits=%d msgs=%q", f.count(), rec.all())
	}
}

func TestPrimaryIsLeftAlone(t *testing.T) {
	f, w, _, c := setup(t, defaults)
	f.set(func(f *fakePatroni) { f.local.Role, f.local.ReplicationState = "primary", "" })
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 {
		t.Fatalf("reinitialized a primary")
	}
}

func TestStuckReplicaIsReinitializedAfterGraceOnly(t *testing.T) {
	f, w, rec, c := setup(t, defaults)
	f.set(stuck)
	ctx := context.Background()
	w.Tick(ctx) // t=0: detected
	c.add(9 * time.Minute)
	w.Tick(ctx)
	if f.count() != 0 {
		t.Fatal("acted before grace")
	}
	c.add(2 * time.Minute)
	w.Tick(ctx) // t=11m: act
	if f.count() != 1 {
		t.Fatalf("want 1 reinit, got %d", f.count())
	}
	// while it rebuilds: no second request
	c.add(time.Minute)
	w.Tick(ctx)
	if f.count() != 1 {
		t.Fatalf("second request during rebuild")
	}
	// rebuilt and streaming
	f.set(func(f *fakePatroni) { f.local.State, f.local.ReplicationState = "running", "streaming" })
	c.add(time.Minute)
	w.Tick(ctx)
	if !strings.Contains(rec.all(), "reinitializing replica") || !strings.Contains(rec.all(), "streaming again") {
		t.Fatalf("missing messages: %q", rec.all())
	}
	// stuck again soon after: min interval holds it back until 1h after the first
	f.set(stuck)
	c.add(time.Minute) // t=14m
	w.Tick(ctx)
	c.add(20 * time.Minute) // t=34m, past grace but within min interval
	w.Tick(ctx)
	if f.count() != 1 {
		t.Fatalf("min interval not honoured: %d", f.count())
	}
	c.add(40 * time.Minute) // t=74m
	w.Tick(ctx)
	if f.count() != 2 {
		t.Fatalf("want second reinit after min interval, got %d", f.count())
	}
}

func TestPausedClusterIsLeftAlone(t *testing.T) {
	f, w, _, c := setup(t, defaults)
	f.set(func(f *fakePatroni) { stuck(f); f.pause = true })
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 {
		t.Fatal("acted on a paused cluster")
	}
}

func TestNoLeaderMeansNoAction(t *testing.T) {
	f, w, rec, c := setup(t, defaults)
	f.set(func(f *fakePatroni) { stuck(f); f.members[0].State = "stopped" })
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 {
		t.Fatal("acted without a leader")
	}
	if strings.Count(rec.all(), "no running leader") != 1 {
		t.Fatalf("want exactly one alert, got %q", rec.all())
	}
}

func TestUnreachableLeaderMeansNoAction(t *testing.T) {
	f, w, rec, c := setup(t, defaults)
	f.set(stuck)
	f.pg.Close() // leader's PostgreSQL port now refuses connections
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 {
		t.Fatal("acted while the leader was unreachable")
	}
	if !strings.Contains(rec.all(), "not reachable from here") {
		t.Fatalf("missing alert: %q", rec.all())
	}
}

func TestLeaderAPIDisagreeingMeansNoAction(t *testing.T) {
	f, w, _, c := setup(t, defaults)
	f.set(func(f *fakePatroni) { stuck(f); f.leader.Role = "replica" })
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 {
		t.Fatal("acted although the leader's own API does not say primary")
	}
}

func TestDryRunNeverPosts(t *testing.T) {
	cfg := defaults
	cfg.DryRun = true
	f, w, rec, c := setup(t, cfg)
	f.set(stuck)
	for i := 0; i < 30; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 || strings.Count(rec.all(), "[dry-run]") != 1 {
		t.Fatalf("reinits=%d msgs=%q", f.count(), rec.all())
	}
}

func TestMaxPerDay(t *testing.T) {
	cfg := defaults
	cfg.MinInterval = time.Minute
	cfg.MaxPerDay = 2
	cfg.RecoveryTimeout = 5 * time.Minute
	f, w, rec, c := setup(t, cfg)
	for i := 0; i < 200; i++ {
		f.set(stuck) // never recovers
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 2 {
		t.Fatalf("want 2 reinits, got %d", f.count())
	}
	if !strings.Contains(rec.all(), "giving up") {
		t.Fatalf("missing give-up alert: %q", rec.all())
	}
}

func TestWrongPasswordIsReported(t *testing.T) {
	f := newFake(t)
	rec := &recorder{}
	c := &clock{t: time.Now()}
	hist, _ := loadHistory("")
	w := newWatcher(defaults, newPatroni(f.srv.URL, "patroni", "wrong"), rec, hist, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.now = c.now
	f.set(stuck)
	for i := 0; i < 20; i++ {
		w.Tick(context.Background())
		c.add(time.Minute)
	}
	if f.count() != 0 || !strings.Contains(rec.all(), "HTTP 401") {
		t.Fatalf("reinits=%d msgs=%q", f.count(), rec.all())
	}
}

func TestHistoryPersists(t *testing.T) {
	path := t.TempDir() + "/state.json"
	h, _ := loadHistory(path)
	now := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	if err := h.record(now); err != nil {
		t.Fatal(err)
	}
	h2, err := loadHistory(path)
	if err != nil || !h2.last().Equal(now) {
		t.Fatalf("got %v %v", h2.last(), err)
	}
}

func TestSecretFromSystemdCredential(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/patroni-password", []byte("s3cret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CREDENTIALS_DIRECTORY", dir)
	t.Setenv("PATRONI_REVIVE_PASSWORD", "")
	got, err := readSecret("", "PATRONI_REVIVE_PASSWORD", "patroni-password")
	if err != nil || got != "s3cret" {
		t.Fatalf("got %q %v", got, err)
	}
	if got, _ := readSecret("", "PATRONI_REVIVE_PASSWORD", "webhook"); got != "" {
		t.Fatalf("missing credential should be empty, got %q", got)
	}
}
