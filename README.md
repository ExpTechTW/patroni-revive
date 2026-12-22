# patroni-revive

English | [繁體中文](README.zh-TW.md)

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

## Preferred-primary failback (optional)

After a failover the primary role stays wherever Patroni moved it. If one member should normally be the primary (closer to the applications, better hardware), start `patroni-revive` on that member with `-prefer-primary`. Enable it on **one** member only.

While that member is a replica, it switches the primary role back (`POST /switchover`) only when **all** of these hold:

1. The local member is a replica, `running` and `replication_state=streaming`.
2. The cluster is not paused, and `GET /cluster` shows a running leader that is not this member.
3. Its replication lag is known and at most `-failback-max-lag` (1 MiB).
4. Conditions 1–3 have held continuously for `-failback-after` (1 h). Any break resets the window. The start of the window is kept in the state file, so a restart does not reset it.
5. The last automatic failback was at least `-failback-cooldown` (6 h) ago.
6. The current leader's API and PostgreSQL port are reachable **from this host**.

It reports the switchover, or its failure. With `-dry-run` it only reports what it would do. For maintenance, `patronictl pause` stops it from acting.

## Install

```sh
go build -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always)" -o patroni-revive ./cmd/patroni-revive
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
| `-prefer-primary` | `PATRONI_REVIVE_PREFER_PRIMARY=1` | off | switch the primary role back to this member when it is a stable replica |
| `-failback-after` | `PATRONI_REVIVE_FAILBACK_AFTER` | `1h` | continuous healthy streaming required before failback |
| `-failback-cooldown` | `PATRONI_REVIVE_FAILBACK_COOLDOWN` | `6h` | minimum time between two automatic failbacks |
| `-failback-max-lag` | `PATRONI_REVIVE_FAILBACK_MAX_LAG` | `1048576` | maximum replication lag in bytes for failback |
| `-dry-run` | `PATRONI_REVIVE_DRY_RUN=1` | off | report instead of acting |
| `-once` | – | – | one check, then exit |
| `-test-notify` | – | – | send a test notification, then exit |
| `-version` | – | – | print the version, then exit |

## Notes

- Tested against Patroni 4.1 (PostgreSQL 18). It relies on `replication_state` in `GET /patroni`, available since Patroni 3.0.
- Reinitializing means a full copy from the leader. It is meant for databases where that is cheap. For large ones, prefer a WAL archive (`restore_command`) so replicas can catch up instead.
- Only the Go standard library is used.

## Layout

| Path | Contents |
|---|---|
| `cmd/patroni-revive/` | entry point: flags, environment, secrets, wiring |
| `internal/patroni/` | client for the local Patroni REST API |
| `internal/revive/` | the decisions (reinitialize, failback) and the state file |
| `internal/notify/` | Discord webhook notifications |
| `deploy/` | systemd unit |

## License

MIT
