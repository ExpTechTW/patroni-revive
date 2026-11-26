# patroni-revive

Automatically reinitialize a [Patroni](https://github.com/patroni/patroni) replica that can no longer catch up — with guards so it never wipes the only good copy.

## Why

Patroni already heals a member whose timeline diverged: `use_pg_rewind`, and with `remove_data_directory_on_rewind_failure` / `remove_data_directory_on_diverged_timelines` it re-clones when rewind is impossible.

It does **not** heal a replica that was down longer than the primary keeps WAL. Once the replication slot is invalidated (`max_slot_wal_keep_size`) and there is no WAL archive to restore from, PostgreSQL on the replica keeps running but never streams again. It stays that way until someone runs `patronictl reinit`.

For small databases a full re-clone takes a minute or two, often less than replaying the WAL would. `patroni-revive` runs that reinit for you.

## How it decides

It runs next to every member and only ever acts on the **local** member, through the local Patroni REST API. Every `-interval` (15 s) it reads `GET /patroni`:

| Local member | Action |
|---|---|
| leader / primary / standby leader | nothing |
| replica, `running` and `replication_state=streaming` | nothing (healthy) |
| Patroni busy (`creating replica`, `restarting`, `stopping`, bootstrap) | nothing; Patroni is already acting |
| cluster paused (`patronictl pause`) | nothing; someone is doing maintenance |
| replica not streaming (any other state) | start a timer |

It reinitializes (`POST /reinitialize`) only when **all** of these hold:

1. The replica has been not streaming for at least `-grace` (10 min).
2. `GET /cluster` shows a running leader that is not this member.
3. That leader's own API, queried **from this host**, says `role=primary state=running`, and its PostgreSQL port accepts a TCP connection **from this host**. This prevents wiping the replica during a network partition, when the clone could not succeed anyway.
4. The last reinitialization was at least `-min-interval` (1 h) ago.
5. Fewer than `-max-per-day` (3) reinitializations happened in the last 24 h. Past that it stops and alerts once.

After triggering, it waits up to `-recovery-timeout` (30 min) for the replica to stream again and reports either way.

Each condition that blocks an action is reported once per episode, so a stuck replica does not flood the channel.

## Install

```sh
go build -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always)" -o patroni-revive .
install -m 755 patroni-revive /usr/local/bin/

install -d -m 700 /etc/patroni-revive
# restapi.authentication.password from patroni.yml (POST endpoints need it)
install -m 600 /dev/stdin /etc/patroni-revive/patroni-password <<< 'your-restapi-password'
# optional: a Discord (or Discord-compatible) incoming webhook URL
install -m 600 /dev/stdin /etc/patroni-revive/webhook <<< 'https://discord.com/api/webhooks/…'

install -m 644 deploy/patroni-revive.service /etc/systemd/system/
systemctl daemon-reload
/usr/local/bin/patroni-revive -webhook-file /etc/patroni-revive/webhook -test-notify
systemctl enable --now patroni-revive
journalctl -u patroni-revive -f
```

The unit runs as a dynamic, unprivileged user. It receives the secrets as systemd credentials (`LoadCredential=`, systemd ≥ 247), which the program reads from `$CREDENTIALS_DIRECTORY`.

## Flags

Every flag can also be set by environment variable.

| Flag | Env | Default | Meaning |
|---|---|---|---|
| `-patroni-url` | `PATRONI_REVIVE_URL` | `http://127.0.0.1:8008` | local Patroni REST API |
| `-user` | `PATRONI_REVIVE_USER` | – | `restapi.authentication.username` |
| `-password-file` | `PATRONI_REVIVE_PASSWORD_FILE` (or `PATRONI_REVIVE_PASSWORD`, or systemd credential `patroni-password`) | – | its password |
| `-webhook-file` | `PATRONI_REVIVE_WEBHOOK_FILE` (or `PATRONI_REVIVE_WEBHOOK_URL`, or systemd credential `webhook`) | – | Discord webhook; omit to only log |
| `-state-file` | `PATRONI_REVIVE_STATE_FILE` | `$STATE_DIRECTORY/state.json` under systemd, else memory only | remembers past reinits across restarts |
| `-interval` | `PATRONI_REVIVE_INTERVAL` | `15s` | check interval |
| `-grace` | `PATRONI_REVIVE_GRACE` | `10m` | not-streaming time before acting |
| `-min-interval` | `PATRONI_REVIVE_MIN_INTERVAL` | `1h` | minimum time between reinits |
| `-max-per-day` | `PATRONI_REVIVE_MAX_PER_DAY` | `3` | give up and alert after this many in 24 h |
| `-recovery-timeout` | `PATRONI_REVIVE_RECOVERY_TIMEOUT` | `30m` | alert if still not streaming after this |
| `-dry-run` | `PATRONI_REVIVE_DRY_RUN=1` | off | report instead of acting |
| `-once` | – | – | one check, then exit |
| `-test-notify` | – | – | send a test notification, then exit |

## Notes

- Tested against Patroni 4.1 (PostgreSQL 18). It relies on `replication_state` in `GET /patroni`, available since Patroni 3.0.
- Reinitializing means a full copy from the leader. It is meant for databases where that is cheap. For large ones, prefer a WAL archive (`restore_command`) so replicas can catch up instead.
- Only the Go standard library is used.

## License

MIT
