// Package revive decides, from the local Patroni member's point of view, when
// to reinitialize a stuck replica and when to fail the primary role back.
package revive

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ExpTechTW/patroni-revive/internal/notify"
	"github.com/ExpTechTW/patroni-revive/internal/patroni"
)

// Config holds the decision thresholds.
type Config struct {
	Interval         time.Duration // how often to look
	Grace            time.Duration // how long a replica may be not streaming before acting
	MinInterval      time.Duration // minimum time between two reinitializations
	MaxPerDay        int           // give up (and say so) after this many in 24h
	RecoveryTimeout  time.Duration // how long a reinitialization may take to reach streaming
	DryRun           bool
	PreferPrimary    bool          // automatically switchover back when this host is a stable replica
	FailbackAfter    time.Duration // how long this replica must stream continuously with low lag before failback
	FailbackCooldown time.Duration // minimum time between two automatic failbacks
	FailbackMaxLag   int64         // maximum replication lag (bytes) allowed for failback stability
}

// Watcher decides, from the local member's point of view only, whether the
// replica on this host is stuck and should be reinitialized.
type Watcher struct {
	cfg      Config
	api      *patroni.Client
	notifier notify.Notifier
	hist     *History
	log      *slog.Logger
	now      func() time.Time

	unhealthySince time.Time
	recovering     bool
	reinitAt       time.Time
	told           map[string]bool // one message per episode and kind
}

// New returns a Watcher acting on the member behind api.
func New(cfg Config, api *patroni.Client, n notify.Notifier, h *History, log *slog.Logger) *Watcher {
	return &Watcher{cfg: cfg, api: api, notifier: n, hist: h, log: log, now: time.Now, told: map[string]bool{}}
}

// Run checks every Interval until ctx is cancelled.
func (w *Watcher) Run(ctx context.Context) {
	t := time.NewTicker(w.cfg.Interval)
	defer t.Stop()
	for {
		w.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func healthy(s patroni.Status) bool { return s.State == "running" && s.ReplicationState == "streaming" }

// busy reports states in which Patroni itself is already acting on PostgreSQL.
func busy(state string) bool {
	switch state {
	case "creating replica", "restarting", "stopping", "running custom bootstrap", "initializing new cluster":
		return true
	}
	return false
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

// Tick runs one check. It is exported to tests through the same package.
func (w *Watcher) Tick(ctx context.Context) {
	now := w.now()
	st, err := w.api.Status(ctx)
	if err != nil {
		w.log.Warn("local Patroni API unreachable; nothing to do", "err", err)
		return
	}
	who := st.Patroni.Scope + "/" + st.Patroni.Name

	if st.Pause {
		w.clearFailback("cluster is paused")
		w.reset("cluster is paused")
		return
	}
	if w.recovering {
		w.clearFailback("")
		w.checkRecovery(ctx, now, st, who)
		return
	}
	if st.Role != "replica" {
		w.clearFailback("")
		w.reset("")
		return
	}
	if healthy(st) {
		if !w.unhealthySince.IsZero() {
			w.log.Info("replica is streaming again on its own", "after", now.Sub(w.unhealthySince).Round(time.Second))
			if len(w.told) > 0 {
				w.send(ctx, fmt.Sprintf("✅ %s: replica is streaming again on its own.", who))
			}
		}
		w.reset("")
		if w.cfg.PreferPrimary {
			w.checkFailback(ctx, now, st, who)
		}
		return
	}
	w.clearFailback("replica not streaming")
	if busy(st.State) {
		w.reset("patroni is busy: " + st.State)
		return
	}

	reason := fmt.Sprintf("state=%s replication_state=%s", st.State, orNone(st.ReplicationState))
	if w.unhealthySince.IsZero() {
		w.unhealthySince = now
		w.log.Warn("replica is not streaming", "member", who, "reason", reason, "grace", w.cfg.Grace)
	}
	down := now.Sub(w.unhealthySince).Round(time.Second)
	if down < w.cfg.Grace {
		return
	}

	cl, err := w.api.Cluster(ctx)
	if err != nil {
		w.log.Warn("cannot read cluster state; not acting", "err", err)
		return
	}
	if cl.Pause {
		w.reset("cluster is paused")
		return
	}
	leader, ok := cl.Leader()
	if !ok || leader.Name == st.Patroni.Name {
		w.once(ctx, "noleader", fmt.Sprintf("⚠️ %s: replica not streaming for %s (%s), but the cluster has no running leader. Not reinitializing.", who, down, reason))
		return
	}
	if err := w.api.CheckLeader(ctx, leader); err != nil {
		w.once(ctx, "leader", fmt.Sprintf("⚠️ %s: replica not streaming for %s (%s), but leader %s is not reachable from here (%v). Not reinitializing: it would wipe this copy.", who, down, reason, leader.Name, err))
		return
	}
	if n := w.hist.since(now.Add(-24 * time.Hour)); n >= w.cfg.MaxPerDay {
		w.once(ctx, "maxperday", fmt.Sprintf("❌ %s: replica not streaming for %s (%s). Already reinitialized %d times in 24h; giving up until a human looks.", who, down, reason, n))
		return
	}
	if last := w.hist.last(); !last.IsZero() && now.Sub(last) < w.cfg.MinInterval {
		w.log.Info("waiting for min interval before another reinitialize", "last", last, "min_interval", w.cfg.MinInterval)
		return
	}
	if w.cfg.DryRun {
		w.once(ctx, "dryrun", fmt.Sprintf("🧪 %s: [dry-run] would reinitialize: replica not streaming for %s (%s), leader %s is healthy.", who, down, reason, leader.Name))
		return
	}

	w.log.Warn("reinitializing replica", "member", who, "down", down, "reason", reason, "leader", leader.Name)
	if err := w.api.Reinitialize(ctx); err != nil {
		w.once(ctx, "reinitfail", fmt.Sprintf("❌ %s: reinitialize request failed: %v", who, err))
		return
	}
	if err := w.hist.record(now); err != nil {
		w.log.Error("cannot save state file", "err", err)
	}
	w.recovering, w.reinitAt = true, now
	w.send(ctx, fmt.Sprintf("🔄 %s: reinitializing replica from leader %s (not streaming for %s, %s).", who, leader.Name, down, reason))
}

func (w *Watcher) checkRecovery(ctx context.Context, now time.Time, st patroni.Status, who string) {
	took := now.Sub(w.reinitAt).Round(time.Second)
	if st.Role == "replica" && healthy(st) {
		w.send(ctx, fmt.Sprintf("✅ %s: replica is streaming again, %s after reinitialize.", who, took))
		w.recovering = false
		w.reset("")
		return
	}
	if took > w.cfg.RecoveryTimeout {
		w.send(ctx, fmt.Sprintf("❌ %s: still not streaming %s after reinitialize (state=%s replication_state=%s). Needs a human.", who, took, st.State, orNone(st.ReplicationState)))
		w.recovering = false
	}
}

func (w *Watcher) checkFailback(ctx context.Context, now time.Time, st patroni.Status, who string) {
	cl, err := w.api.Cluster(ctx)
	if err != nil {
		w.log.Warn("failback: cannot read cluster state", "err", err)
		return
	}
	if cl.Pause {
		w.clearFailback("cluster is paused")
		return
	}
	leader, ok := cl.Leader()
	if !ok || leader.Name == st.Patroni.Name {
		w.clearFailback("no remote leader")
		return
	}
	self, ok := cl.Member(st.Patroni.Name)
	if !ok {
		w.clearFailback("local member missing from cluster view")
		return
	}
	lag, ok := self.LagBytes()
	if !ok || lag > w.cfg.FailbackMaxLag {
		w.clearFailback(fmt.Sprintf("lag too high or unknown (known=%v lag=%d)", ok, lag))
		return
	}

	if w.hist.HealthySince.IsZero() {
		if err := w.hist.setHealthySince(now); err != nil {
			w.log.Error("cannot save failback stability start", "err", err)
		}
		w.log.Info("preferred primary is streaming with low lag; waiting before failback",
			"member", who, "leader", leader.Name, "lag", lag, "after", w.cfg.FailbackAfter)
	}
	stable := now.Sub(w.hist.HealthySince).Round(time.Second)
	if stable < w.cfg.FailbackAfter {
		return
	}
	if last := w.hist.lastFailback(); !last.IsZero() && now.Sub(last) < w.cfg.FailbackCooldown {
		w.log.Info("waiting for failback cooldown", "last", last, "cooldown", w.cfg.FailbackCooldown)
		return
	}
	if err := w.api.CheckLeader(ctx, leader); err != nil {
		w.log.Warn("failback: leader not reachable; waiting", "leader", leader.Name, "err", err)
		return
	}
	if w.cfg.DryRun {
		w.once(ctx, "failback-dryrun", fmt.Sprintf("🧪 %s: [dry-run] would switchover primary from %s (healthy streaming replica for %s, lag=%d B).", who, leader.Name, stable, lag))
		return
	}

	w.log.Warn("failing back primary role", "member", who, "leader", leader.Name, "stable", stable, "lag", lag)
	if err := w.api.Switchover(ctx, leader.Name, st.Patroni.Name); err != nil {
		w.once(ctx, "failback-fail", fmt.Sprintf("❌ %s: failback switchover from %s failed: %v", who, leader.Name, err))
		return
	}
	if err := w.hist.recordFailback(now); err != nil {
		w.log.Error("cannot save failback state", "err", err)
	}
	w.told = map[string]bool{}
	w.send(ctx, fmt.Sprintf("🔄 %s: switched primary back from %s (healthy streaming replica for %s, lag=%d B).", who, leader.Name, stable, lag))
}

func (w *Watcher) clearFailback(why string) {
	if !w.hist.HealthySince.IsZero() {
		if why != "" {
			w.log.Info("resetting failback stability window", "why", why)
		}
		if err := w.hist.setHealthySince(time.Time{}); err != nil {
			w.log.Error("cannot clear failback stability window", "err", err)
		}
	}
	delete(w.told, "failback-dryrun")
	delete(w.told, "failback-fail")
}

func (w *Watcher) reset(why string) {
	if why != "" && !w.unhealthySince.IsZero() {
		w.log.Info("not acting", "why", why)
	}
	w.unhealthySince = time.Time{}
	for k := range w.told {
		if k != "failback-dryrun" && k != "failback-fail" {
			delete(w.told, k)
		}
	}
}

func (w *Watcher) once(ctx context.Context, kind, msg string) {
	if w.told[kind] {
		return
	}
	w.told[kind] = true
	w.send(ctx, msg)
}

func (w *Watcher) send(ctx context.Context, msg string) {
	w.log.Warn(msg)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := w.notifier.Notify(ctx, msg); err != nil {
		w.log.Error("notification failed", "err", err)
	}
}
