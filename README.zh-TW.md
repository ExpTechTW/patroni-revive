# patroni-revive

[English](README.md) | 繁體中文

自動重建一個已經追不上的 [Patroni](https://github.com/patroni/patroni) 副本，並且設了多道防護，絕不會把唯一完好的那份資料清掉。

## 為什麼需要

Patroni 本身會修復時間線分岔的成員：`use_pg_rewind`；搭配 `remove_data_directory_on_rewind_failure`／`remove_data_directory_on_diverged_timelines`，rewind 做不到時還會重新複製。

但它**不會**處理「副本離線的時間比主庫保留 WAL 還久」的情況。一旦複寫槽失效（`max_slot_wal_keep_size`），又沒有 WAL 封存可以補，副本上的 PostgreSQL 雖然還在跑，卻再也不會串流。這個狀態會一直持續，直到有人手動執行 `patronictl reinit`。

資料庫不大時，全量重新複製只要一兩分鐘，常常比重播 WAL 還快。`patroni-revive` 就是替你執行這個 reinit。

## 判斷方式

它跟每個成員跑在同一台主機上，只透過本機的 Patroni REST API 操作**本機**成員。每隔 `-interval`（15 秒）讀一次 `GET /patroni`：

| 本機成員 | 動作 |
|---|---|
| leader／primary／standby leader | 不做事 |
| 副本，`running` 且 `replication_state=streaming` | 不做事（健康） |
| Patroni 正在處理（`creating replica`、`restarting`、`stopping`、bootstrap） | 不做事；Patroni 已經在處理 |
| 叢集已暫停（`patronictl pause`） | 不做事；有人在維護 |
| 副本沒在串流（其他任何狀態） | 開始計時 |

只有在以下條件**全部**成立時，才會重建（`POST /reinitialize`）：

1. 副本已經持續沒在串流至少 `-grace`（10 分鐘）。
2. `GET /cluster` 顯示有一個正在運作、而且不是本機的 leader。
3. **從本機**查詢那個 leader 自己的 API，回報 `role=primary state=running`，而且它的 PostgreSQL port **從本機**連得上 TCP。這是為了避免在網路分區時清掉副本——那種情況下就算重建也不會成功。
4. 距離上一次重建至少 `-min-interval`（1 小時）。
5. 過去 24 小時內的重建次數少於 `-max-per-day`（3 次）。超過就停手，並通知一次。

觸發之後，最多等 `-recovery-timeout`（30 分鐘）讓副本恢復串流，成功或失敗都會回報。

擋下動作的每個原因，在同一次事件中只回報一次，卡住的副本不會洗版。

## 優先主庫自動切回（選用）

發生 failover 之後，主庫會留在 Patroni 切過去的那台。如果某個成員平常就應該當主庫（離應用程式比較近、硬體比較好），在那個成員上用 `-prefer-primary` 啟動 `patroni-revive`。只能在**一個**成員上開。

當那個成員是副本時，只有在以下條件**全部**成立時，才會把主庫切回來（`POST /switchover`）：

1. 本機成員是副本，`running` 且 `replication_state=streaming`。
2. 叢集沒有暫停，而且 `GET /cluster` 顯示有一個正在運作、不是本機的 leader。
3. 複寫延遲是已知的，而且不超過 `-failback-max-lag`（1 MiB）。
4. 條件 1～3 已經連續成立 `-failback-after`（1 小時）。中間只要中斷一次就重新計時。計時的起點存在狀態檔裡，程式重啟也不會重算。
5. 距離上一次自動切回至少 `-failback-cooldown`（6 小時）。
6. 目前的 leader 的 API 和 PostgreSQL port **從本機**都連得上。

切換成功或失敗都會回報。加上 `-dry-run` 時只回報會做什麼，不會真的切換。維護時執行 `patronictl pause`，它就不會動作。

## 安裝

```sh
go build -trimpath -ldflags "-s -w -X main.version=$(git describe --tags --always)" -o patroni-revive ./cmd/patroni-revive
install -m 755 patroni-revive /usr/local/bin/

install -d -m 700 /etc/patroni-revive
# patroni.yml 裡的 restapi.authentication.password（POST 端點需要）
install -m 600 /dev/stdin /etc/patroni-revive/patroni-password <<< 'your-restapi-password'
# 選用：Discord（或相容 Discord 格式）的 incoming webhook 網址
install -m 600 /dev/stdin /etc/patroni-revive/webhook <<< 'https://discord.com/api/webhooks/…'

install -m 644 deploy/patroni-revive.service /etc/systemd/system/
systemctl daemon-reload
/usr/local/bin/patroni-revive -webhook-file /etc/patroni-revive/webhook -test-notify
systemctl enable --now patroni-revive
journalctl -u patroni-revive -f
```

這個 unit 以動態產生的無特權使用者執行。機密以 systemd credentials 傳入（`LoadCredential=`，systemd ≥ 247），程式自己從 `$CREDENTIALS_DIRECTORY` 讀取。

## 參數

每個參數也都可以用環境變數設定。

| 參數 | 環境變數 | 預設值 | 說明 |
|---|---|---|---|
| `-patroni-url` | `PATRONI_REVIVE_URL` | `http://127.0.0.1:8008` | 本機的 Patroni REST API |
| `-user` | `PATRONI_REVIVE_USER` | – | `restapi.authentication.username` |
| `-password-file` | `PATRONI_REVIVE_PASSWORD_FILE`（或 `PATRONI_REVIVE_PASSWORD`，或 systemd credential `patroni-password`） | – | 上面那個使用者的密碼 |
| `-webhook-file` | `PATRONI_REVIVE_WEBHOOK_FILE`（或 `PATRONI_REVIVE_WEBHOOK_URL`，或 systemd credential `webhook`） | – | Discord webhook；不設就只寫 log |
| `-state-file` | `PATRONI_REVIVE_STATE_FILE` | systemd 下是 `$STATE_DIRECTORY/state.json`，否則只存在記憶體 | 記住過去的重建紀錄，重啟後還在 |
| `-interval` | `PATRONI_REVIVE_INTERVAL` | `15s` | 檢查間隔 |
| `-grace` | `PATRONI_REVIVE_GRACE` | `10m` | 副本沒在串流多久之後才動作 |
| `-min-interval` | `PATRONI_REVIVE_MIN_INTERVAL` | `1h` | 兩次重建之間的最短間隔 |
| `-max-per-day` | `PATRONI_REVIVE_MAX_PER_DAY` | `3` | 24 小時內重建達到這個次數就停手並通知 |
| `-recovery-timeout` | `PATRONI_REVIVE_RECOVERY_TIMEOUT` | `30m` | 重建後過了這麼久還沒恢復串流就通知 |
| `-prefer-primary` | `PATRONI_REVIVE_PREFER_PRIMARY=1` | 關閉 | 本機是穩定的副本時，把主庫切回本機 |
| `-failback-after` | `PATRONI_REVIVE_FAILBACK_AFTER` | `1h` | 切回之前需要連續健康串流多久 |
| `-failback-cooldown` | `PATRONI_REVIVE_FAILBACK_COOLDOWN` | `6h` | 兩次自動切回之間的最短間隔 |
| `-failback-max-lag` | `PATRONI_REVIVE_FAILBACK_MAX_LAG` | `1048576` | 允許切回的最大複寫延遲（bytes） |
| `-dry-run` | `PATRONI_REVIVE_DRY_RUN=1` | 關閉 | 只回報，不真的動作 |
| `-once` | – | – | 檢查一次就結束 |
| `-test-notify` | – | – | 送一則測試通知就結束 |
| `-version` | – | – | 印出版本就結束 |

## 注意事項

- 在 Patroni 4.1（PostgreSQL 18）上測試過。它依賴 `GET /patroni` 裡的 `replication_state`，這個欄位從 Patroni 3.0 開始才有。
- 重建代表從 leader 全量複製一份，適合複製成本低的資料庫。資料庫很大的話，建議改用 WAL 封存（`restore_command`），讓副本補 WAL 追上，而不是重建。
- 只使用 Go 標準函式庫。

## 目錄結構

| 路徑 | 內容 |
|---|---|
| `cmd/patroni-revive/` | 進入點：參數、環境變數、讀取機密、組裝各元件 |
| `internal/patroni/` | 本機 Patroni REST API 的 client |
| `internal/revive/` | 判斷邏輯（重建、切回）與狀態檔 |
| `internal/notify/` | Discord webhook 通知 |
| `deploy/` | systemd unit |

## 授權

MIT
