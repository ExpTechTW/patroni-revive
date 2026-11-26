// patroni-revive reinitializes a Patroni replica that can no longer catch up.
//
// Patroni already rewinds or re-clones a member whose timeline diverged, but a
// replica that falls behind further than the primary keeps WAL (replication
// slot invalidated, no archive) stays "running" without streaming until
// someone runs `patronictl reinit`. This tool runs next to each member and
// does that, with guards, through the local Patroni REST API.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var version = "dev"

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func envInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// readSecret reads a secret from, in order: the given file, the environment
// variable, or the systemd credential of that name (LoadCredential=).
func readSecret(path, envKey, credential string) (string, error) {
	if path == "" {
		if v := os.Getenv(envKey); v != "" {
			return v, nil
		}
		dir := os.Getenv("CREDENTIALS_DIRECTORY")
		if dir == "" {
			return "", nil
		}
		path = filepath.Join(dir, credential)
		if _, err := os.Stat(path); err != nil {
			return "", nil
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func main() {
	var (
		url         = flag.String("patroni-url", env("PATRONI_REVIVE_URL", "http://127.0.0.1:8008"), "local Patroni REST API")
		user        = flag.String("user", env("PATRONI_REVIVE_USER", ""), "REST API user for POST /reinitialize (restapi.authentication)")
		passFile    = flag.String("password-file", env("PATRONI_REVIVE_PASSWORD_FILE", ""), "file holding the REST API password (or set PATRONI_REVIVE_PASSWORD)")
		hookFile    = flag.String("webhook-file", env("PATRONI_REVIVE_WEBHOOK_FILE", ""), "file holding a Discord webhook URL (or set PATRONI_REVIVE_WEBHOOK_URL)")
		stateFile   = flag.String("state-file", env("PATRONI_REVIVE_STATE_FILE", ""), "where to remember past reinitializations (empty: memory only)")
		interval    = flag.Duration("interval", envDuration("PATRONI_REVIVE_INTERVAL", 15*time.Second), "check interval")
		grace       = flag.Duration("grace", envDuration("PATRONI_REVIVE_GRACE", 10*time.Minute), "how long a replica may be not streaming before it is reinitialized")
		minInterval = flag.Duration("min-interval", envDuration("PATRONI_REVIVE_MIN_INTERVAL", time.Hour), "minimum time between two reinitializations")
		maxPerDay   = flag.Int("max-per-day", envInt("PATRONI_REVIVE_MAX_PER_DAY", 3), "stop and alert after this many reinitializations in 24h")
		recovery    = flag.Duration("recovery-timeout", envDuration("PATRONI_REVIVE_RECOVERY_TIMEOUT", 30*time.Minute), "alert if the replica is not streaming this long after a reinitialize")
		dryRun      = flag.Bool("dry-run", env("PATRONI_REVIVE_DRY_RUN", "") == "1", "only report what would be done")
		once        = flag.Bool("once", false, "run one check and exit")
		testNotify  = flag.Bool("test-notify", false, "send a test notification and exit")
		showVersion = flag.Bool("version", false, "print version and exit")
	)
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	if *showVersion {
		fmt.Println(version)
		return
	}
	fatal := func(msg string, args ...any) { log.Error(msg, args...); os.Exit(2) }

	password, err := readSecret(*passFile, "PATRONI_REVIVE_PASSWORD", "patroni-password")
	if err != nil {
		fatal("cannot read password file", "err", err)
	}
	if *user != "" && password == "" {
		fatal("-user is set but no password was given")
	}
	hook, err := readSecret(*hookFile, "PATRONI_REVIVE_WEBHOOK_URL", "webhook")
	if err != nil {
		fatal("cannot read webhook file", "err", err)
	}
	var notifier Notifier = logOnly{}
	if hook != "" {
		notifier = newDiscord(hook)
	}
	if *interval <= 0 || *grace <= 0 || *maxPerDay < 1 {
		fatal("interval and grace must be > 0, max-per-day >= 1")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *testNotify {
		host, _ := os.Hostname()
		if err := notifier.Notify(ctx, fmt.Sprintf("✅ patroni-revive %s on %s: test notification.", version, host)); err != nil {
			fatal("test notification failed", "err", err)
		}
		log.Info("test notification sent", "webhook", hook != "")
		return
	}

	if *stateFile == "" && os.Getenv("STATE_DIRECTORY") != "" { // systemd StateDirectory=
		*stateFile = filepath.Join(strings.Split(os.Getenv("STATE_DIRECTORY"), ":")[0], "state.json")
	}
	hist, err := loadHistory(*stateFile)
	if err != nil {
		fatal("cannot read state file", "err", err)
	}
	cfg := Config{Interval: *interval, Grace: *grace, MinInterval: *minInterval, MaxPerDay: *maxPerDay, RecoveryTimeout: *recovery, DryRun: *dryRun}
	w := newWatcher(cfg, newPatroni(*url, *user, password), notifier, hist, log)
	log.Info("patroni-revive starting", "version", version, "patroni", *url, "grace", *grace,
		"min_interval", *minInterval, "max_per_day", *maxPerDay, "dry_run", *dryRun,
		"auth", password != "", "webhook", hook != "", "state_file", *stateFile)
	if *once {
		w.Tick(ctx)
		return
	}
	w.Run(ctx)
}
