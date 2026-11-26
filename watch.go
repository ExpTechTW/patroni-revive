package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// Config holds the decision thresholds.
type Config struct {
	Interval        time.Duration // how often to look
	Grace           time.Duration // how long a replica may be not streaming before acting
	MinInterval     time.Duration // minimum time between two reinitializations
	MaxPerDay       int           // give up (and say so) after this many in 24h
	RecoveryTimeout time.Duration // how long a reinitialization may take to reach streaming
	DryRun          bool
}

// Watcher decides, from the local member's point of view only, whether the
// replica on this host is stuck and should be reinitialized.
type Watcher struct {
	cfg    Config
	api    *Patroni
	notify Notifier
	hist   *history
	log    *slog.Logger
	now    func() time.Time

	unhealthySince time.Time
	recovering     bool
	reinitAt       time.Time
	told           map[string]bool // one message per episode and kind
}

func newWatcher(cfg Config, api *Patroni, n Notifier, h *history, log *slog.Logger) *Watcher {
	return &Watcher{cfg: cfg, api: api, notify: n, hist: h, log: log, now: time.Now, told: map[string]bool{}}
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

func healthy(s Status) bool { return s.State == "running" && s.ReplicationState == "streaming" }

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
		w.reset("cluster is paused")
		return
	}
	if w.recovering {
		w.checkRecovery(ctx, now, st, who)
		return
	}
	if st.Role != "replica" {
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
		return
	}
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

func (w *Watcher) checkRecovery(ctx context.Context, now time.Time, st Status, who string) {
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

func (w *Watcher) reset(why string) {
	if why != "" && !w.unhealthySince.IsZero() {
		w.log.Info("not acting", "why", why)
	}
	w.unhealthySince = time.Time{}
	w.told = map[string]bool{}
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
	if err := w.notify.Notify(ctx, msg); err != nil {
		w.log.Error("notification failed", "err", err)
	}
}
