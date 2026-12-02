# Factory 账号池实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal：** 用 Go 写一个只在内网使用的服务，把团队自有的 Factory 账号放进一个池子，对外提供 Claude 协议接口，给 Claude Code 使用。

**Architecture：**
- 单进程。账号状态、调度、成员密钥都放在内存里，请求路径上不读数据库。
- SQLite（WAL 模式）由唯一的写库协程负责写入：令牌轮换同步提交，用量记录批量写入。
- 上游的地址、请求头、提示词前缀、模型映射全部来自配置。测试一律使用内置的模拟上游。

**Tech Stack：** Go 1.27、标准库 `net/http`、`modernc.org/sqlite` v1.44.3（纯 Go，不用 CGO）、原生 JS 管理台（通过 `embed` 打包）、Docker。

**Spec：** `docs/superpowers/specs/2026-12-01-factory-pool-design.md`（下称"设计稿"，§ 表示设计稿章节）

## Global Constraints

- **Go 环境**：Go 不在 PATH 里。执行任何命令前先运行 `export PATH=/home/node/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.27.4.linux-amd64/bin:$PATH CGO_ENABLED=0`。`go.mod` 中的模块名为 `factorypool`，`go 1.27`。
- **依赖**：唯一的第三方依赖是 `modernc.org/sqlite v1.44.3`（本机模块缓存里已有）。其他功能只用标准库，包括限速、指标、JWT 载荷解析。
- **上游参数**：一律从 `config.Upstream` 读取。默认值只能写在 `internal/config/upstream.go` 的 `DefaultUpstream()` 里。
- **敏感数据**：明文令牌、提示词、回复内容不写入数据库，也不写入日志。日志里如需引用凭据，只能写账号 ID。
- **账号伪装的边界（§5.5）**：只注入全局静态请求头；不按账号伪造设备或机器指纹；去掉 `metadata.user_id`；不向上游转发成员密钥和客户端的任何凭据头。
- **返回给 Claude Code 的错误**：使用 Anthropic 格式 `{"type":"error","error":{"type":"...","message":"..."}}`。
- **管理台**：界面文案使用中文。
- **默认值**（全部可以用环境变量覆盖）：

  | 配置项 | 默认值 |
  |---|---|
  | 单账号并发 | 2 |
  | 排队最长等待 | 30s |
  | 排队上限 | 1000 |
  | 换号重试 | 2 次 |
  | 续期并发 | 8 |
  | 续期速率 | 5/s |
  | 续期提前量 | 30m |
  | 请求体上限 | 32MB |
  | 用量明细保留 | 30 天 |
  | 备份间隔 | 15m |
  | 备份保留份数 | 96 |
  | 监听地址 | `127.0.0.1:8080` |

- **SQLite pragma**：`journal_mode=WAL`、`synchronous=FULL`、`foreign_keys=ON`、`busy_timeout=5000`。数据库文件、`master.key` 和 `admin.token` 的权限都是 0600。
- **提交**：每个任务至少提交一次。提交信息用英文，并以 `Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>` 结尾（按会话当时的署名规则；本分支全部提交均为此值）。

## Review Focus

下面五类情况，设计稿只是隐含提到，最容易出问题。每一类都已在负责的任务里配了测试。

1. **Claude Code 中途按 Esc 打断流式请求。** 要取消上游请求、释放账号占用，用量状态记为 `canceled`，账号不受惩罚。测试 `TestClientCancelReleasesLeaseNoPenalty` 在 Task 8。
2. **长时间思考期间上游只发 `ping`。** 任何字节（包括 ping）都要重置空闲超时，长任务不能被误断。测试 `TestPumpPingsResetIdle` 在 Task 7。
3. **上游返回 200，但第一个 SSE 事件就是 `error`。** 这时还没向客户端写任何字节，应当按上游失败换号重试。测试 `TestErrorFirstEventFailsOver` 在 Task 8。
4. **重复导入已在池中的账号（重新登录）。** 按身份识别：只更新原账号的凭据，并恢复为可用，绝不出现两个条目抢同一个账号。测试 `TestImportDuplicateIdentityReplacesCred` 在 Task 9。
5. **请求或续期进行中，管理员停用或删除了账号。** 在途请求正常结束；释放后账号不能回到可用集合；续期结果不写回已删除的账号。测试分别是 Task 3 的 `TestRemoveWhileLeased`、Task 5 的 `TestDeletedAccountRefreshNotPersisted`、Task 9 的 `TestDeleteAccountWhileInFlight`。

---

## 文件结构

```
cmd/factory-pool/main.go          入口：信号处理、配置加载、启动 app
cmd/loadtest/main.go              压测工具（Task 13）
internal/config/                  环境变量配置 Config + 上游配置 Upstream
internal/vault/                   AES-GCM 加密、主密钥文件、成员密钥生成与摘要
internal/store/                   SQLite：表结构、锁文件、写库协程、各类读写、在线备份
internal/pool/                    内存账号池：空闲集合、两选一、单账号并发、排队、粘性、暂停堆
internal/refresh/                 OAuth 续期客户端、续期器（到期堆、限速、轮换安全）
internal/proxy/                   请求改写、SSE 计量与流式转发、/v1/* 处理、成员鉴权与限流
internal/admin/                   管理 API、账号导入、设备码登录、管理台静态页面（web/）
internal/metrics/                 手写的 Prometheus 文本格式指标
internal/mockupstream/            模拟 Factory：会轮换的续期接口、messages、count_tokens、models、设备码
internal/app/                     装配、启动加载、优雅关闭、定时备份、恢复安全模式
Dockerfile, compose.yaml, .env.example, README.md
docs/upstream.md                  核实过的上游参数及出处（Task 15）
```

---

### Task 1: 配置与加密

**Files:**
- Create: `go.mod`, `internal/config/config.go`, `internal/config/upstream.go`, `internal/vault/vault.go`
- Test: `internal/config/config_test.go`, `internal/vault/vault_test.go`

**Interfaces:**
- Produces:
  - `config.Load(getenv func(string) string) (config.Config, error)`
  - `config.Config` 的字段：`Listen, DataDir, BackupDir string; BackupInterval time.Duration; BackupKeep, AccountConcurrency, QueueMax, MaxFailover, RefreshConcurrency, StickyMax int; QueueWait, FirstByteTimeout, StreamIdleTimeout, RefreshLead, UsageRetention, StickyTTL, ShutdownGrace time.Duration; RefreshRate float64; BodyLimit int64; MasterKeyB64, AdminToken string`
  - `config.Upstream`（JSON 结构，见下）、`config.DefaultUpstream() Upstream`、`(Upstream) Validate() error`
  - `vault.New(key []byte) (*Vault, error)`：key 必须是 32 字节
  - `(*Vault) Seal(aad string, plain []byte) []byte`：输出格式为 12 字节随机 nonce 加密文
  - `(*Vault) Open(aad string, blob []byte) ([]byte, error)`
  - `vault.LoadOrCreateKey(path string) ([]byte, error)`
  - `vault.NewMemberKey() (plain, digest, prefix string)`：`plain` 是 `fpk_` 加 32 字节随机数的 base64url；`digest` 是 SHA-256 的十六进制；`prefix` 是 `plain` 的前 10 个字符
  - `vault.Digest(s string) string`

**环境变量与默认值：**

| 变量 | 默认值 |
|---|---|
| `FP_LISTEN` | `127.0.0.1:8080` |
| `FP_DATA_DIR` | `./data` |
| `FP_BACKUP_DIR` | 空（关闭备份） |
| `FP_BACKUP_INTERVAL` | `15m` |
| `FP_BACKUP_KEEP` | `96` |
| `FP_ACCOUNT_CONCURRENCY` | `2` |
| `FP_QUEUE_WAIT` | `30s` |
| `FP_QUEUE_MAX` | `1000` |
| `FP_MAX_FAILOVER` | `2` |
| `FP_BODY_LIMIT` | `33554432` |
| `FP_FIRST_BYTE_TIMEOUT` | `300s` |
| `FP_STREAM_IDLE_TIMEOUT` | `180s` |
| `FP_REFRESH_CONCURRENCY` | `8` |
| `FP_REFRESH_RATE` | `5` |
| `FP_REFRESH_LEAD` | `30m` |
| `FP_USAGE_RETENTION` | `720h` |
| `FP_STICKY_TTL` | `1h` |
| `FP_STICKY_MAX` | `100000` |
| `FP_SHUTDOWN_GRACE` | `30s` |
| `FP_MASTER_KEY` | 可选，base64 编码的 32 字节 |
| `FP_ADMIN_TOKEN` | 可选 |

所有整数和时长都必须大于 0，`FP_BACKUP_DIR` 除外。

**`Upstream` 字段：**

| 字段 | JSON 名 | 说明 |
|---|---|---|
| `MessagesURL` | `messages_url` | 默认 `https://api.factory.ai/api/llm/a/v1/messages` |
| `CountTokensURL` | `count_tokens_url` | 为空时在本地估算 |
| `ModelsURL` | `models_url` | 为空时导入账号跳过探测 |
| `TokenURL` | `token_url` | 没有默认值。为空时导入和续期都报"未配置续期地址" |
| `ClientID` | `client_id` | |
| `TokenFormat` | `token_format` | `json`（默认）或 `form` |
| `DeviceAuthURL` | `device_auth_url` | 为空时不启用设备码登录 |
| `StaticHeaders` | `static_headers` | `map[string]string` |
| `SystemPrefix` | `system_prefix` | |
| `BetaAllowlist` | `beta_allowlist` | 默认 `["interleaved-thinking-2025-05-14","fine-grained-tool-streaming-2025-05-14"]` |
| `QuotaPatterns` | `quota_patterns` | 默认 `["quota","usage limit","insufficient credit"]`，匹配时不区分大小写 |
| `QuotaCooldown` | `quota_cooldown` | 写成时长字符串，默认 `"1h"` |

`Validate`：`MessagesURL` 必须非空且是 http(s) 绝对地址；其余四个 URL 要么为空，要么是 http(s) 绝对地址；`QuotaCooldown` 必须能被 `time.ParseDuration` 解析且严格大于 0；`TokenFormat` 只能是 `json` 或 `form`；`StaticHeaders` 里不能出现 `authorization`、`x-api-key`、`host`、`content-length`。

> 执行期裁定 T1-c（已实现）：`MessagesURL` 和 `QuotaCooldown` 的强制要求是在 Task 1 审查后加的。`Validate` 是管理员在线改上游配置时唯一的守门人，空的 `MessagesURL` 会让网关一个请求都发不出去，无法解析的 `QuotaCooldown` 会让额度耗尽的账号被反复命中。后续任务不要把这两条放宽回去。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestLoadDefaults` | `Load(空)` 得到 `AccountConcurrency==2`、`QueueWait==30*time.Second`、`BodyLimit==33554432`、`Listen=="127.0.0.1:8080"` |
  | `TestLoadRejectsZero` | `FP_ACCOUNT_CONCURRENCY=0` 时返回错误 |
  | `TestUpstreamValidate` | 静态头里有 `Authorization` 时报错；`token_format:"xml"` 时报错 |
  | `TestSealOpenRoundtrip` | 加密再解密，得到原文 |
  | `TestOpenWrongAADFails` | 用 `Seal("acc-1",x)` 的结果调用 `Open("acc-2",·)`，返回错误 |
  | `TestOpenTamperFails` | 篡改任意 1 字节后解密，返回错误 |
  | `TestLoadOrCreateKey` | 第一次调用创建文件，权限为 `0600`，长度 32；第二次调用返回相同内容 |
  | `TestNewMemberKey` | 以 `fpk_` 开头；`Digest(plain)==digest`；连续两次生成的结果不同 |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/config/ ./internal/vault/`。预期结果：FAIL，原因是相关定义还不存在。
- [ ] **Step 3: 实现。** 写 `go.mod` 和上述 Interfaces 中列出的接口。
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test ./internal/config/ ./internal/vault/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: config and vault"`

---

### Task 2: SQLite 存储与写库协程

**Files:**
- Create: `internal/store/{store.go,schema.go,lock.go,writer.go,accounts.go,members.go,usage.go,settings.go,backup.go}`
- Test: `internal/store/store_test.go`

**Interfaces:**
- Consumes：无
- Produces：

```go
var ErrLocked, ErrNotFound error
func Open(dir string) (*Store, error) // flock(dir/LOCK, LOCK_EX|LOCK_NB)，打开 dir/pool.db
func (s *Store) Close() error         // 先把排队中的用量写完，再关闭
type AccountRow struct{ ID, Name, Identity, State, LastError string; Concurrency int; Cred []byte; CredVersion, AccessExp, CooldownUntil, RefreshedAt, CreatedAt int64 }
func (s *Store) LoadAccounts(ctx) ([]AccountRow, error)
func (s *Store) InsertAccount(ctx, AccountRow) error
func (s *Store) SaveCred(ctx, id string, cred []byte, version, accessExp, refreshedAt int64) error // 同步写，提交后才返回；WHERE cred_version < version；行不存在时返回 ErrNotFound
type AccountPatch struct{ Name *string; State *string; Concurrency *int; LastError *string }
func (s *Store) PatchAccount(ctx, id string, p AccountPatch) error
func (s *Store) SetAccountStateAsync(id, state, lastError string, cooldownUntil int64) // 进入异步队列
func (s *Store) DeleteAccount(ctx, id string) error
type MemberRow struct{ ID, Name, Digest, Prefix string; RPM, Concurrency int; Enabled bool; CreatedAt int64 }
func (s *Store) LoadMembers/InsertMember/PatchMember/DeleteMember
type ModelRow struct{ Alias, Upstream string; Listed bool }
func (s *Store) LoadModels(ctx) ([]ModelRow, error); ReplaceModels(ctx, []ModelRow) error
type UsageRecord struct{ At int64; MemberID, AccountID, Model, Status string; HTTPStatus int; Input, Output, CacheRead, CacheWrite, DurationMS int64 }
func (s *Store) RecordUsage(UsageRecord) bool // 非阻塞，队列满（容量 8192）时丢弃并返回 false
type UsageQuery struct{ GroupBy string /* member|account|model|day */; From, To int64 }
type UsageAgg struct{ Key string; Requests, Errors, Input, Output, CacheRead, CacheWrite int64 }
func (s *Store) QueryUsage(ctx, UsageQuery) ([]UsageAgg, error) // 查 usage_daily
func (s *Store) PurgeUsage(ctx, before int64) (int64, error)
func (s *Store) GetSetting/PutSetting(ctx, k string[, v string]); GetMeta/SetMeta
func (s *Store) Audit(actor, action, target string) // 异步
func (s *Store) ListAudit(ctx, limit int) ([]AuditRow, error)
func (s *Store) Backup(ctx, path string) error
```

**表：**

| 表 | 主键 | 其他 |
|---|---|---|
| `meta` | `k` | `v` |
| `settings` | `k` | `v` |
| `accounts` | `id` | 列与 `AccountRow` 一一对应；`identity` 唯一 |
| `members` | `id` | `digest` 唯一 |
| `models` | `alias` | `upstream`、`listed` |
| `usage` | `id` 自增 | 列与 `UsageRecord` 对应；在 `at` 上建索引 |
| `usage_daily` | `day, member_id, account_id, model` | `requests, errors, input, output, cache_read, cache_write` |
| `audit` | `id` | `at, actor, action, target` |

**写库协程：**
- 写连接设 `MaxOpenConns=1`，只由一个协程持有。读连接池另开一个 `*sql.DB`，设 `MaxOpenConns=4`、`query_only`。
- 同步操作通过 `do(ctx, func(*sql.Tx) error) error` 执行，提交之后才返回。
- 异步操作（用量、状态、审计）积累到 256 条或等满 200ms 时批量提交。写入 `usage` 时，在同一个事务里更新 `usage_daily`。

**备份：**
1. 在写连接上执行 `VACUUM INTO 'path.tmp'`。
2. 打开 tmp 文件，写入 `meta backup_snapshot=1`，然后关闭。
3. 对 tmp 文件执行 fsync，再重命名为 `path`。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestOpenTwiceSameDirFails` | 对同一目录第二次 `Open` 返回 `errors.Is(err, ErrLocked)` |
  | `TestSaveCredDurableOnReturn` | `SaveCred` 返回后，另开一个独立的 `sql.Open` 连接读到新的 `cred_version` |
  | `TestSaveCredRejectsOlderVersion` | 先写 v3，再写 v2，结果仍是 v3 |
  | `TestSaveCredDeletedAccount` | `DeleteAccount` 之后调用 `SaveCred`，返回 `ErrNotFound` |
  | `TestUsageBatchingAndDaily` | 调 1000 次 `RecordUsage`，然后 `Close`，再重新 `Open`：`usage` 有 1000 行，`usage_daily` 的 `requests` 合计 1000 |
  | `TestBackupMarksSnapshotOnly` | `Backup` 产生的副本中 `backup_snapshot=="1"`，原库没有这个键 |
  | `TestDBFilePerm` | `pool.db` 的权限是 `0600` |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/store/`。预期结果：FAIL。
- [ ] **Step 3: 实现。** 执行 `go get modernc.org/sqlite@v1.44.3`，然后实现上述接口。
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/store/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: sqlite store with single writer"`

---

### Task 3: 内存账号池与调度器

**Files:**
- Create: `internal/pool/{pool.go,account.go,sticky.go,cooldown.go}`
- Test: `internal/pool/pool_test.go`, `internal/pool/bench_test.go`

**Interfaces:**
- Produces：

```go
type State uint8 // Active, Cooling, NeedsLogin, Disabled；String() 依次返回 "active","cooling","needs_login","disabled"
type Options struct{ DefaultCap int; QueueWait time.Duration; QueueMax int; StickyTTL time.Duration; StickyMax int; QuotaCooldown func() time.Duration; Now func() time.Time; Seed int64; OnNeedsRefresh func(id string); OnStateChange func(Snapshot) }
type AccountInit struct{ ID, Name, Identity string; State State; Cap int; AccessToken, RefreshToken string; AccessExp, RefreshedAt, CooldownUntil time.Time; CredVersion int64; LastError string }
type Snapshot struct{ ID, Name, Identity, LastError string; State State; Inflight, Cap int; AccessExp, CooldownUntil, RefreshedAt time.Time; RecentTokens float64 }
type Lease struct{ AccountID, AccessToken string }
type OutcomeKind uint8 // OK, Unauthorized, Forbidden, RateLimited, Quota, ServerError, Network
type Outcome struct{ Kind OutcomeKind; RetryAfter time.Duration; Message string }
var ErrOverloaded error
func New(Options) *Pool
func (p *Pool) Run(ctx)                     // 每秒调用一次 expireCooldowns
func (p *Pool) Upsert(AccountInit)          // id 已存在：替换凭据、状态、cap，保留 inflight 和粘性；用于重新导入时恢复 Active
func (p *Pool) Remove(id string)
func (p *Pool) SetDisabled(id string, b bool)
func (p *Pool) SetCap(id string, cap int)   // cap 为 0 表示使用 DefaultCap
func (p *Pool) Acquire(ctx, stickyKey string, exclude []string) (*Lease, error)
func (l *Lease) Release(tokens int64)       // 可以重复调用，只生效一次
func (p *Pool) Report(id string, o Outcome)   // 无租约的调用方用它，按当前凭据版本处理
func (l *Lease) Report(o Outcome)             // 有租约时必须用它（裁定 T3-c）
func (p *Pool) UpdateToken(id, access, refresh string, exp time.Time, version int64) bool // 仅当账号不存在时返回 false
func (p *Pool) Credentials(id string) (refresh string, version int64, ok bool)
func (p *Pool) MarkNeedsLogin(id, reason string)
func (p *Pool) FindByIdentity(identity string) (id string, ok bool)
func (p *Pool) Get(id string) (Snapshot, bool)
type ListFilter struct{ State string; Query string; Offset, Limit int }
func (p *Pool) List(ListFilter) ([]Snapshot, int) // 按 Name 排序
type Stats struct{ Active, Cooling, NeedsLogin, Disabled, Inflight, Waiting int }
func (p *Pool) Stats() Stats
func (p *Pool) expireCooldowns() // 测试直接调用
```

**调度算法**（签名决定不了的部分，按下面实现）：
- **锁**：用一把 `sync.Mutex`，临界区内的操作都是 O(1)。
- **`free` 集合**：用切片加位置索引实现，交换删除，增删都是 O(1)。账号同时满足以下条件才在 `free` 里：
  - 状态是 Active
  - `inflight < cap`
  - 令牌不是 stale
- **Acquire 的步骤：**
  1. 如果 `stickyKey` 非空，且粘性表命中的账号在 `free` 中、又不在 `exclude` 里，直接用这个账号。
  2. 否则从 `free` 里随机取两个不在 `exclude` 中的账号，最多尝试 8 次。两个中选 `inflight` 更小的；`inflight` 相同时，选 `RecentTokens` 更小的。
  3. 选中的账号如果 `AccessExp` 距离现在不足 60 秒：标记为 stale，移出 `free`，调用 `OnNeedsRefresh(id)`，然后重新选。
  4. 成功后 `inflight++`。达到 cap 时把账号移出 `free`，并更新粘性表。
  5. `free` 中没有可选账号时：等待者数量已达 `QueueMax`，立即返回 `ErrOverloaded`；否则加入 FIFO 等待队列，等到 `QueueWait` 超时后返回 `ErrOverloaded`。
- **Release 的步骤：**
  1. `inflight--`。
  2. `RecentTokens` 按半衰期 1 小时衰减后，再加上本次的 tokens。
  3. 如果账号重新满足进入 `free` 的条件：有等待者时，直接把这个账号交给队首等待者；没有就放回 `free`。
  4. 账号已删除或已停用时，不放回 `free`。
- **粘性表**：用 `container/list` 加 map 实现 LRU，容量上限 `StickyMax`，条目过期时间为 `StickyTTL`。
- **暂停堆**：用最小堆存 `(until, id)`。`expireCooldowns` 弹出所有已到期且 `until` 与账号当前记录一致的条目，把这些账号恢复为 Active 并唤醒等待者。
- **Report 的处理规则：**

  | 结果 | 处理 |
  |---|---|
  | `OK` | 把 429 计数 `fails429` 清零 |
  | `Unauthorized` | `RefreshedAt` 距今不到 5 分钟：标记为 NeedsLogin。否则：标记为 stale，移出 `free`，调用 `OnNeedsRefresh` |
  | `Forbidden` | 标记为 NeedsLogin |
  | `RateLimited` | 暂停时长：有 `RetryAfter` 就用它；没有就用 `30s << fails429`，上限 30 分钟。之后 `fails429++` |
  | `Quota` | 暂停时长：有 `RetryAfter` 就用它；没有就用 `QuotaCooldown()` |
  | `ServerError` | 暂停 30 秒 |
  | `Network` | 暂停 10 秒 |

  每次状态变化都调用 `OnStateChange`。

- [ ] **Step 1: 写失败测试。** 测试统一用注入的假时钟（`Now`）和固定的 `Seed`。

  | 测试 | 断言 |
  |---|---|
  | `TestAcquireRespectsCap` | 1 个账号，cap 为 2：前两次 Acquire 成功；第三次阻塞；Release 一个之后，第三次在 100ms 内拿到 |
  | `TestQueueTimeoutOverloaded` | `QueueWait=50ms`，账号全满，返回 `ErrOverloaded`，耗时不少于 50ms |
  | `TestQueueFullOverloadedImmediately` | `QueueMax=1`，已有 1 个等待者，新请求立即返回 `ErrOverloaded`，耗时少于 5ms |
  | `TestWaitersFIFO` | 3 个等待者依次加入，Release 3 次，按加入顺序拿到账号 |
  | `TestP2CPrefersIdle` | 2 个账号，A 的 `inflight` 为 1，下一次 Acquire 拿到 B |
  | `TestStickyReuseAndFallback` | 同一个 key 两次拿到同一个账号；该账号满了之后换成别的账号，并且粘性表更新为新账号 |
  | `TestExcludeSkipsTried` | `exclude` 包含 A 时，永远不会拿到 A |
  | `TestReport429Backoff` | 连续 3 次 `RateLimited`，暂停到期时间依次为 now+30s、now+60s、now+120s；`RetryAfter=7s` 时为 now+7s |
  | `TestReport401` | `RefreshedAt` 为 now−1m 时变成 NeedsLogin；为 now−1h 时调用 `OnNeedsRefresh`，状态仍是 Active，但不在 `free` 中 |
  | `TestCooldownExpiry` | 暂停的账号在时钟前进 31s 后调用 `expireCooldowns`，可以被 Acquire 拿到 |
  | `TestExpiringTokenSkipped` | `AccessExp` 为 now+30s 的账号不会被选中，且触发一次 `OnNeedsRefresh` |
  | `TestUpdateTokenRestoresFree` | stale 的账号 `UpdateToken` 返回 true，之后可以被 Acquire 拿到 |
  | `TestRemoveWhileLeased` | 账号被租用时 `Remove`；之后 `Release` 不 panic、`Stats` 中没有这个账号、`UpdateToken` 返回 false |
  | `TestDisableWhileLeased` | 账号被租用时停用，`Release` 之后 Acquire 拿不到它 |

  `bench_test.go` 中加 `BenchmarkAcquireRelease10k`：1 万个账号，用 `b.RunParallel` 跑。

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/pool/`。预期结果：FAIL。
- [ ] **Step 3: 实现。** 按上面的算法实现。
- [ ] **Step 4: 运行测试和基准。** 命令：`go test -race ./internal/pool/ && go test -bench AcquireRelease10k -run x ./internal/pool/`。预期结果：PASS，且基准结果低于 2µs/op。
- [ ] **Step 5: 提交。** `git commit -m "feat: in-memory account pool scheduler"`

---

### Task 4: 模拟 Factory 上游

**Files:**
- Create: `internal/mockupstream/mock.go`
- Test: `internal/mockupstream/mock_test.go`

**Interfaces:**
- Produces：

```go
type Behavior struct{ Status int; RetryAfter, Body string; Events []string /* 完整 SSE 事件文本 */; EventGap, FirstByteDelay, PingEvery time.Duration; HangAfterEvents int /* >0：发完 N 个事件后挂起 */ }
type Server struct{ URL string /* 以下省略 */ }
func New() *Server                       // httptest.Server
func (s *Server) Close()
func (s *Server) Issue(identity string) (refreshToken string)
func (s *Server) SetTokenTTL(d time.Duration)          // 默认 8h
func (s *Server) Script(identity string, b Behavior)   // 设置该身份后续 messages 的响应方式
func (s *Server) DropAfterRotate(identity string, n int) // 接下来 n 次续期：先轮换令牌，再断开连接
func (s *Server) RefreshCount(identity string) int
func (s *Server) Requests() []Recorded                 // Recorded{Path string; Header http.Header; Body []byte; Identity string; Canceled bool}
func (s *Server) ApproveDevice(userCode, identity string)
func DefaultStreamEvents(model string) []string        // message_start → content_block_* → message_delta → message_stop
```

**路由：**
- `POST /token`：
  - 同时接受 JSON 和 form 请求体，字段为 `grant_type`、`refresh_token`、`client_id`、`device_code`。
  - 每个刷新令牌只能用一次，复用时返回 `400 {"error":"invalid_grant"}`。
  - 成功时返回 `{access_token, refresh_token, expires_in}`。`access_token` 用三段式 JWT 格式，载荷包含 `sub`、`email`、`exp`，不签名。
- `POST /device`：返回 `{device_code, user_code, verification_uri, verification_uri_complete, interval:1, expires_in:600}`。
- `POST /v1/messages`：
  - 校验 Bearer 令牌有效且未过期。不通过时返回 401。
  - 通过后按 `Script` 设置的行为响应；没设置的默认返回 `DefaultStreamEvents`。
  - `stream:false` 时返回 JSON，并带 `usage`。
  - 检测到客户端断开时记录 `Canceled`。
- `POST /v1/messages/count_tokens`：返回 `{"input_tokens":42}`。
- `GET /models`：令牌有效返回 200，否则 401。

- [ ] **Step 1: 写失败测试。**
  - `TestMockRotation`：用同一个刷新令牌续期两次，第二次返回 400，响应里包含 `invalid_grant`。
  - `TestMockStream`：默认的 SSE 响应依次出现 `message_start` 和 `message_stop` 两个事件。
- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/mockupstream/`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "test: mock factory upstream"`

---

### Task 5: OAuth 续期客户端与续期器

**Files:**
- Create: `internal/refresh/{oauth.go,jwt.go,refresher.go,limiter.go}`
- Test: `internal/refresh/refresher_test.go`, `internal/refresh/oauth_test.go`

**Interfaces:**
- Consumes：`pool.Pool`（`UpdateToken`、`Credentials`、`MarkNeedsLogin`）、`vault.Vault`、`config.Upstream`、`mockupstream`（仅测试用）
- Produces：

```go
type TokenSet struct{ Access, Refresh string; Expires time.Time; Identity, Email string }
var ErrInvalidGrant, ErrNoTokenURL error
type UncertainError struct{ Err error } // 请求已发出后超时或连接被重置
type OAuth struct{ HTTP *http.Client; Upstream func() config.Upstream; Now func() time.Time }
func (o *OAuth) Refresh(ctx, refreshToken string) (TokenSet, error)
func ParseJWT(tok string) (sub, email string, exp time.Time, ok bool) // 只解析载荷，不校验签名
func SealCred(v *vault.Vault, id, access, refresh string) []byte    // 明文为 JSON {"a":..,"r":..}，AAD 为 id
func OpenCred(v *vault.Vault, id string, blob []byte) (access, refresh string, err error)
type CredStore interface{ SaveCred(ctx context.Context, id string, cred []byte, version, accessExp, refreshedAt int64) error }
type Options struct{ Concurrency int; Rate float64; Lead time.Duration; Paused bool; Now func() time.Time; Seed int64; Log *slog.Logger }
func New(o *OAuth, p *pool.Pool, s CredStore, v *vault.Vault, opt Options) *Refresher
func (r *Refresher) Run(ctx)                   // ctx 结束后，等在途续期（包括写库）完成再返回
func (r *Refresher) Schedule(id string, exp time.Time)
func (r *Refresher) Urgent(id string)          // 把该账号的到期时间设为 now，放到堆顶
func (r *Refresher) RefreshNow(ctx, id string) error
func (r *Refresher) Forget(id string)
func (r *Refresher) Resume(); func (r *Refresher) Paused() bool; func (r *Refresher) Unpersisted() int
```

**OAuth 规则：**
- 请求：POST 到 `TokenURL`。请求体按 `TokenFormat` 编码（json 或 form），字段为 `grant_type=refresh_token`、`refresh_token`，`ClientID` 非空时再加 `client_id`。
- 失败：响应状态为 400 或 401，且响应体包含 `invalid_grant`，返回 `ErrInvalidGrant`。
- 过期时间：依次取 `expires_in`、JWT 的 `exp`，都没有时取 now+8h。
- 身份：取 JWT 的 `sub`。

**续期器规则：**
- **单飞**：同一账号同一时间只能有一个续期在执行。每个账号一个 in-flight 标记，后来的调用者等待并共享结果。
- **排期**：
  - 正常情况下，到期时间 = `exp − Lead − rand[0, 10%×(exp−now)]`。
  - 已过期、或者已经进入提前量窗口的账号：到期时间 = `now + rand[0, 60s)`。
- **执行**：工作池大小为 `Concurrency`，再加一个令牌桶，速率为 `Rate`/s，桶容量为 `Concurrency`。
- **成功时，必须按以下顺序：**
  1. `version+1`，然后 `SaveCred`（同步写库）。
  2. `pool.UpdateToken`。
  3. 重新 `Schedule`。
- **失败与边界情况：**

  | 情况 | 处理 |
  |---|---|
  | `SaveCred` 返回 `ErrNotFound` | 账号已被删除。不再 `UpdateToken`，调用 `Forget` |
  | `SaveCred` 返回其他错误 | 照常 `UpdateToken`；把新凭据放进 pending，每 5 秒重试写库；记 ERROR 日志，只写账号 ID |
  | `ErrInvalidGrant` | `MarkNeedsLogin(id, "刷新令牌已失效")` |
  | `UncertainError` | 2 秒后用旧令牌重试一次。重试成功，按成功流程处理；重试返回 `ErrInvalidGrant`，`MarkNeedsLogin(id, "续期结果不确定，令牌已失效，请重新登录")` |
  | 其他错误 | 依次在 1m、2m、4m 后重试，间隔最长 15m。账号在原令牌过期前照常可用 |

- **Paused**：不执行任何续期，但照常接收 `Schedule` 和 `Urgent`。`Resume` 之后按到期时间执行。

- [ ] **Step 1: 写失败测试。** 关键测试的代码形态：

  ```go
  func TestRefreshPersistsBeforeSwap(t *testing.T) {
      // fakeStore.SaveCred 被调用时，读取 pool 中的 access token，断言它仍是旧值；
      // RefreshNow 返回后，断言 pool 中是新值，且 mock.RefreshCount("u1")==1
  }
  func TestPersistFailureKeepsNewTokenAndRetries(t *testing.T) {
      // fakeStore 的前 2 次 SaveCred 返回错误：
      // RefreshNow 之后 Unpersisted()==1，pool 中已是新令牌；
      // 等待 ≤12s 后 Unpersisted()==0；mock.RefreshCount==1，确认没有再次续期
  }
  ```

  其余测试：

  | 测试 | 断言 |
  |---|---|
  | `TestInvalidGrantMarksNeedsLogin` | 用已经用过的令牌续期，账号状态变为 NeedsLogin |
  | `TestUncertainRotatedThenGrantFails` | `DropAfterRotate(u,1)` 后，账号变为 NeedsLogin，且原因包含"不确定" |
  | `TestUncertainRetrySucceeds` | 第一次请求在 mock 轮换之前就断开，重试成功，账号仍为 Active |
  | `TestSingleFlight` | 10 个协程同时调用 `RefreshNow` 和 `Urgent`，`RefreshCount==1` |
  | `TestRateLimit` | `Rate=10`、`Concurrency=8`，20 个已到期账号全部续期完，耗时不少于 1.2s |
  | `TestStartupSpread` | 对 1000 个已过期账号调用 `Schedule`，调用期间续期次数为 0；所有到期时间都落在 `[now, now+60s)` |
  | `TestPausedThenResume` | `Paused` 时 500ms 内续期次数为 0；`Resume` 后 2s 内完成续期 |
  | `TestShutdownWaitsPersist` | `SaveCred` 阻塞 200ms，此时取消 ctx；`Run` 在 `SaveCred` 完成之后才返回 |
  | `TestDeletedAccountRefreshNotPersisted` | `SaveCred` 返回 `ErrNotFound` 时不调用 `UpdateToken`，且之后不再排期这个账号 |
  | `TestParseJWT` | 能从 mock 签发的令牌中解析出 `sub`、`email`、`exp`；非 JWT 字符串返回 `ok=false` |
  | `TestTokenFormatForm` | `TokenFormat:"form"` 时，请求的 `Content-Type` 是 `application/x-www-form-urlencoded` |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/refresh/`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/refresh/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: token refresher with rotation-safe persistence"`

---

### Task 6: 请求改写

**Files:**
- Create: `internal/proxy/rewrite.go`, `internal/proxy/models.go`
- Test: `internal/proxy/rewrite_test.go`

**Interfaces:**
- Consumes：`store.ModelRow`、`config.Upstream`
- Produces：

```go
type ModelMap struct{ /* 构造后不可变 */ }
func NewModelMap(rows []store.ModelRow) *ModelMap
func (m *ModelMap) Resolve(name string) (upstream string, ok bool) // 先精确匹配别名，再精确匹配上游 ID
func (m *ModelMap) Listed() []string                              // listed=true 的别名，按顺序
type RequestError struct{ Status int; Type, Message string }
type Rewritten struct{ Body []byte; Model, UpstreamModel, SessionID string; Stream bool }
func Rewrite(body []byte, h http.Header, mm *ModelMap, up config.Upstream) (Rewritten, error)
func UpstreamHeaders(in http.Header, up config.Upstream, accessToken string) http.Header
```

**改写规则：**
- 顶层先解码成 `map[string]json.RawMessage`，只改动下面几个字段，其余字段的原始字节保持不变。
- **模型**：`model` 换成映射后的上游 ID。映射不到时返回 `RequestError{400, "invalid_request_error", "未知模型 X，可用：a, b"}`。
- **metadata**：删除 `metadata.user_id`。删除后如果 `metadata` 为空，把整个 `metadata` 也删掉。
- **SystemPrefix**（非空时）：
  - `system` 是数组：在最前面插入 `{"type":"text","text":prefix}`。
  - `system` 是字符串：改成 `[{"type":"text","text":prefix},{"type":"text","text":原字符串}]`。
  - `system` 不存在：设为前缀块。
- **SessionID**：优先取请求头 `X-Claude-Code-Session-Id`；没有时取 `metadata.user_id` 中 `session_` 之后的部分；都没有就是空。必须在删除 `metadata.user_id` 之前提取。

**请求头规则：**
- 只保留以下几项：
  - `anthropic-version`，客户端没带时默认 `2023-06-01`
  - 过滤后的 `anthropic-beta`：按逗号拆开，只保留 `BetaAllowlist` 中的值；过滤后为空就不发这个头
  - `Content-Type: application/json`
  - `Accept`
- 加上 `StaticHeaders` 中的全部头，最后设置 `Authorization: Bearer <access>`。
- 客户端的 `Authorization`、`x-api-key`、`Cookie`、`X-Forwarded-*`、`User-Agent`（`StaticHeaders` 里没设置时）一律不转发。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestRewriteAlias` | 别名 `claude-sonnet-4-5` 映射为 `claude-sonnet-4-5-20250929` |
  | `TestRewriteUpstreamIDDirect` | 直接请求上游 ID，原样通过 |
  | `TestRewriteUnknownModel` | 状态码 400；`Message` 包含所有 listed 别名 |
  | `TestRewriteStripsUserIDKeepsOtherMetadata` | 删除 `user_id`，保留 `metadata.foo` |
  | `TestRewriteDropsEmptyMetadata` | 删完 `user_id` 后 `metadata` 为空，整个字段被删除 |
  | `TestRewritePreservesBytes` | 输出中 `messages`、`tools`、`thinking` 的原始字节与输入完全一致，包括其中的 `cache_control` |
  | `TestSystemPrefixString` | `system` 为字符串时，结果是两个 text 块 |
  | `TestSystemPrefixArray` | `system` 为数组时，前缀块插在最前面，原数组的 `cache_control` 不变 |
  | `TestSessionID` | 请求头优先；只有 metadata 时取 `session_` 之后的部分 |
  | `TestBetaAllowlist` | `a,interleaved-thinking-2025-05-14,b` 过滤后只剩 `interleaved-thinking-2025-05-14` |
  | `TestUpstreamHeadersDropClientCreds` | 输出中没有 `x-api-key`、`Cookie`；`Authorization` 是账号令牌 |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/proxy/ -run 'Rewrite|System|Session|Beta|UpstreamHeaders'`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: claude request rewrite"`

---

### Task 7: SSE 计量与流式转发

**Files:**
- Create: `internal/proxy/sse.go`, `internal/proxy/pump.go`
- Test: `internal/proxy/sse_test.go`, `internal/proxy/pump_test.go`

**Interfaces:**
- Produces：

```go
type Meter struct{ Input, Output, CacheRead, CacheWrite int64; SawStop bool; ErrType string }
func (m *Meter) Feed(chunk []byte)                       // 增量解析，事件可以跨 chunk；单行超过 1MB 时不解析，但照常转发
func ParseUsage(body []byte) Meter                       // 非流式响应
type Event struct{ Raw []byte; Name string; Data []byte }
func PeekFirstEvent(r *bufio.Reader, max int) (Event, error) // 读到第一个空行结束的事件为止，最多读 max 字节
var ErrIdleTimeout, ErrClientGone error
func Pump(ctx context.Context, w http.ResponseWriter, src io.Reader, prefix []byte, idle time.Duration, m *Meter) (int64, error)
func WriteSSEError(w http.ResponseWriter, typ, msg string) // 写 "event: error\ndata: {...}\n\n" 并 flush
```

**用量规则：**
- 来自 `message_start.message.usage`：`input_tokens`、`cache_creation_input_tokens`（记为 CacheWrite）、`cache_read_input_tokens`、`output_tokens`。
- 来自 `message_delta.usage.output_tokens`：这个值是累计的，取最后一次。如果同一事件里也带有 input 或 cache 字段，就用它覆盖之前的值。
- `event: error`：把 `ErrType` 设为 `error.type`。
- 收到 `message_stop` 时：`SawStop=true`。

**Pump 规则：**
- 先把 `prefix` 写出去，再按 32KB 缓冲块循环：读一块、写一块、`Flush` 一次。
- 每次读到字节（包括 ping）都重置空闲计时器。
- 超过 `idle` 没有新字节时，返回 `ErrIdleTimeout`。
- ctx 被取消或写入失败时，返回 `ErrClientGone`。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestMeterSplitChunks` | 把默认流逐字节 `Feed`，结果与整块 `Feed` 相同 |
  | `TestMeterCumulativeOutput` | 两个 delta 的 output 分别为 10 和 25，`Output==25` |
  | `TestMeterErrorEvent` | 收到 `overloaded_error` 后，`ErrType=="overloaded_error"` |
  | `TestPeekFirstEvent` | 读出第一个事件，`Name=="message_start"`，并且 `Raw` 与输入的前缀字节一致 |
  | `TestPumpPingsResetIdle` | 每 40ms 一个 ping，idle 为 100ms，持续 500ms，最后正常 EOF，返回 `err==nil` |
  | `TestPumpIdleTimeout` | 源静默 200ms，idle 为 100ms，返回 `ErrIdleTimeout` |
  | `TestPumpFlushesEachChunk` | 3 个间隔 10ms 写入的 chunk，Flush 至少 3 次 |
  | `TestPumpClientGone` | ctx 被取消后返回 `ErrClientGone` |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/proxy/ -run 'Meter|Peek|Pump'`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/proxy/ -run 'Meter|Peek|Pump'`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: sse metering and streaming pump"`

---

### Task 8: `/v1` 处理器（messages、count_tokens、models）与成员鉴权

**Files:**
- Create: `internal/proxy/{handler.go,members.go,upstream.go,errors.go}`, `internal/metrics/metrics.go`
- Test: `internal/proxy/handler_test.go`, `internal/proxy/members_test.go`

**Interfaces:**
- Consumes：
  - Task 3 的 `pool.Pool`
  - Task 6 的 `Rewrite`、`UpstreamHeaders`、`ModelMap`
  - Task 7 的 `Meter`、`PeekFirstEvent`、`Pump`、`WriteSSEError`
  - Task 2 的 `store.UsageRecord`
- Produces：

```go
type Member struct{ ID, Name string; RPM, Concurrency int }
type Members struct{ /* 内存表：digest → *Member，外加计数器 */ }
func NewMembers(rows []store.MemberRow) *Members
func (m *Members) Upsert(store.MemberRow); func (m *Members) Remove(id string)
func (m *Members) Authenticate(r *http.Request) (*Member, bool) // 先看 Bearer，再看 x-api-key
func (m *Members) Begin(mem *Member) (release func(), err error)  // 并发和 RPM 限制；0 表示不限；超限返回 *RequestError{429,"rate_limit_error",...}
type UsageSink interface{ RecordUsage(store.UsageRecord) bool }
type Deps struct{ Pool *pool.Pool; Members *Members; Models func() *ModelMap; Upstream func() config.Upstream; Usage UsageSink; HTTP *http.Client; Cfg config.Config; Metrics *metrics.Registry; Log *slog.Logger }
func NewHandler(d Deps) http.Handler     // POST /v1/messages, POST /v1/messages/count_tokens, GET /v1/models
func NewUpstreamClient(cfg config.Config) *http.Client // MaxIdleConns 1024, MaxIdleConnsPerHost 512, IdleConnTimeout 90s, ResponseHeaderTimeout=FirstByteTimeout, ForceAttemptHTTP2
func WriteError(w http.ResponseWriter, status int, typ, msg string)
// metrics
type Registry struct{}; func NewRegistry() *Registry
func (r *Registry) Counter(name string, labels ...string) *Counter // (*Counter).Inc()/Add(n)
func (r *Registry) GaugeFunc(name string, f func() float64)
func (r *Registry) WriteText(w io.Writer)
```

**`/v1/messages` 处理流程：**
1. 鉴权：失败返回 401 `authentication_error`。
2. 成员限流：`Begin`。
3. 读请求体：用 `http.MaxBytesReader(BodyLimit)`，超限返回 413 `request_too_large`。
4. `Rewrite`。
5. 粘性键 = `member.ID + ":" + SessionID`；`SessionID` 为空时粘性键也为空。
6. 循环，最多 `1+MaxFailover` 次：
   - `Acquire(ctx, stickyKey, tried)`。返回 `ErrOverloaded` 时，向客户端返回 529 `overloaded_error`。
   - 向上游发请求，按下表分类处理。
7. 记录用量，并且在任何情况下（`defer`）都要 `Release`。

**上游响应分类：**

| 上游结果 | 处理 |
|---|---|
> 执行期裁定 T3-c（已实现）：下表的 `Report(...)` 一律指 **`lease.Report(...)`**，不是 `p.Report(id, ...)`。租约会带上签发时的凭据版本，让池子忽略旧令牌带来的迟到 401/403。用错方法会让「兄弟请求的迟到 401 把刚续期成功的账号打成 NeedsLogin」这个缺陷复活——默认单账号并发是 2，正常运行就会触发。

| 连接错误，且还没写出任何字节 | `Report(Network)`，换号 |
| 401 / 403 | `Report(Unauthorized / Forbidden)`，换号 |
| 429，且响应体命中 `QuotaPatterns` | `Report(Quota, RetryAfter)`，换号 |
| 429，未命中 `QuotaPatterns` | `Report(RateLimited, RetryAfter)`，换号 |
| 402，或 403 且命中 `QuotaPatterns` | `Report(Quota)`，换号 |
| 5xx | `Report(ServerError)`，换号 |
| 其他 4xx | 把状态码和响应体原样返回给客户端，不惩罚账号 |
| 2xx，流式 | 先 `PeekFirstEvent`：如果是 `error` 事件，按 `Report(ServerError)` 处理并换号；否则把响应头和 peek 到的事件作为 `prefix`，调用 `Pump` |
| 2xx，非流式 | 读完响应体（上限 64MB），`ParseUsage`，然后返回 |

- `RetryAfter` 支持秒数和 HTTP 日期两种格式。
- 换号次数用完后，把最后一次上游的状态码和响应体返回给客户端。如果最后一次是连接错误，返回 502 `api_error`。

**`Pump` 出错时：**

| 错误 | 处理 |
|---|---|
| `ErrIdleTimeout` | `WriteSSEError("api_error","upstream idle timeout")`，`Report(ServerError)`，用量状态记为 `timeout` |
| `ErrClientGone` | 取消上游请求，不调用 `Report`，用量状态记为 `canceled` |

**用量状态与 tokens：**
- 用量状态只取以下几种：`ok`、`upstream_error`、`client_error`、`canceled`、`timeout`、`overloaded`。
- 调用 `Release` 时传入的 tokens 为 `Input + Output`。

**`count_tokens`：**
- `CountTokensURL` 非空时：Acquire 一个账号，把请求转发过去。
- 为空时：本地估算，返回 `{"input_tokens": ceil(len(system+messages+tools 的原始 JSON 字节)/4)}`。

**`/v1/models`：**
- 返回 `{"data":[{"type":"model","id":alias,"display_name":alias,"created_at":"2025-01-01T00:00:00Z"}...],"has_more":false,"first_id":...,"last_id":...}`。

**指标：**
- `fp_requests_total{status}`
- `fp_upstream_responses_total{code}`
- `fp_usage_dropped_total`

- [ ] **Step 1: 写失败测试。** 测试环境：`httptest` + `mockupstream` + 真实的 `pool`、`refresh`，再加一个假的 `UsageSink`。

  | 测试 | 断言 |
  |---|---|
  | `TestMessagesStreamHappyPath` | 客户端收到的字节与 mock 发出的完全一致；`UsageSink` 收到 Input 和 Output；mock 看到的请求里 `model` 是映射后的、`Authorization` 是账号令牌、没有 `metadata.user_id`、没有 `fpk_` 字符串 |
  | `TestMessagesNonStream` | JSON 原样返回，用量被记录 |
  | `TestAuthBearerAndXAPIKey` | 两种鉴权方式都能通过；未知密钥返回 401，`error.type=="authentication_error"` |
  | `TestFailoverOn429BeforeOutput` | A 被设为返回 429，请求由 B 完成；A 的状态变为 Cooling |
  | `TestFailoverOn401TriggersRefresh` | A 返回 401，请求由 B 完成；A 在 2 秒内续期完成并恢复可用（mock 的 `RefreshCount(A)==1`） |
  | `TestErrorFirstEventFailsOver` | A 的第一个事件就是 `overloaded_error`，请求由 B 完成，客户端只收到 B 的事件 |
  | `TestNoFailoverAfterOutput` | A 设置 `HangAfterEvents:2`，idle 为 200ms：客户端收到 A 的 2 个事件，再收到 `event: error`；mock 只收到 1 个请求 |
  | `TestClientCancelReleasesLeaseNoPenalty` | 流式进行中取消客户端请求：mock 记录到 `Canceled`；200ms 内 `Stats().Inflight==0`；A 仍为 Active；用量状态为 `canceled` |
  | `TestAllBusyReturns529` | 只有 1 个账号，cap 为 1，`QueueWait=100ms`，两个并发请求中第二个收到 529 `overloaded_error` |
  | `TestBodyLimit413` | 请求体超过 `BodyLimit`，返回 413 |
  | `TestMemberConcurrencyLimit` | 成员并发上限为 1，同时发第二个请求，返回 429 `rate_limit_error` |
  | `TestQuotaErrorCoolsAccount` | A 返回 429，响应体为 `{"error":{"message":"usage limit reached"}}`；A 的暂停到期时间约为 now+1h |
  | `TestOther4xxPassThroughNoPenalty` | 上游返回 400，客户端也收到 400；A 仍为 Active，不换号 |
  | `TestCountTokensLocalAndPassthrough` | 没配置 URL 时返回本地估算值；配置后返回 mock 给出的 42 |
  | `TestModelsList` | 返回的 `data` 只包含 listed 别名 |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/proxy/`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/proxy/ ./internal/metrics/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: /v1 messages proxy with failover and usage"`

---

### Task 9: 管理 API、账号导入、指标与健康检查

**Files:**
- Create: `internal/admin/{api.go,accounts.go,importer.go,members.go,usage.go,settings.go}`
- Test: `internal/admin/api_test.go`, `internal/admin/importer_test.go`

**Interfaces:**
- Consumes：`store.Store`、`pool.Pool`、`refresh.Refresher`/`OAuth`/`SealCred`、`proxy.Members`、`vault`、`metrics.Registry`
- Produces：

```go
type Deps struct{ Store *store.Store; Pool *pool.Pool; Refresher *refresh.Refresher; OAuth *refresh.OAuth; Vault *vault.Vault; Members *proxy.Members; Metrics *metrics.Registry; AdminDigest string; Upstream func() config.Upstream; SetUpstream func(config.Upstream); SetModels func([]store.ModelRow); HTTP *http.Client; SafeMode func() bool; Resume func() error }
func New(d Deps) *API
func (a *API) Handler() http.Handler // 挂在 /admin/api/ 下，另外提供 GET /metrics
type ImportResult struct{ Line int; AccountID, Name string; Replaced bool; Error string }
func (a *API) Import(ctx, text string) []ImportResult
```

**导入规则（`Import`）：**

1. **解析输入。** 支持四种格式：
   - 每行一个纯令牌；
   - 每行一个 JSON 对象，形如 `{"refresh_token":..,"name"?:..}`；
   - 整段是一个 JSON 数组，元素同上；
   - 整段是一个 `auth.json` 风格的对象 `{"access_token","refresh_token"}`。

   单次最多 500 条，最多 4 条并行处理。
2. **续期验证。** 用 `OAuth.Refresh` 续期一次，失败的这条结果记 `Error`，不入库。
3. **确定身份和名称。**
   - 身份：JWT 的 `sub`；没有 `sub` 时用 `"fp:"+Digest(原令牌)[:16]`。
   - 名称：依次取 `name`、`email`、`"account-"+id[:8]`。
   - **账号 ID 必须是 32 个小写十六进制字符**（16 字节随机数的 hex 编码），由单一函数生成，并配一个测试断言生成的 ID 能通过 `refresh.pendingPath` 的校验（执行期裁定 T5-g）。原因：续期器用账号 ID 作为未落库凭据的溢出文件名。含 `/` 的 ID（标准 base64 约 28% 命中）拿不到溢出文件保护，崩溃或强杀会丢掉这一代凭据、账号只能重新登录；超长或含 NUL 的 ID 还会让该账号的凭据永久挂起。十六进制同时消除大小写不敏感文件系统上的 ID 冲突。不要用标准 base64、不要用可由用户输入决定的 ID。
4. **身份已存在**（`FindByIdentity` 命中）：
   - 在原 `id` 上 `SaveCred(version+1)`，然后 `PatchAccount(State=active, LastError="")`。
   - 调用 `pool.Upsert`，传入新凭据并把 `State` 设为 Active。
   - 结果中 `Replaced=true`。
5. **身份不存在**：`InsertAccount`（同步写库），然后 `pool.Upsert`。
6. **两种情况最后都要 `Refresher.Schedule`。**
7. **探测（仅当 `ModelsURL` 非空）。** 用新的 access token 调用 `GET ModelsURL`。不是 2xx 时：
   - 账号**照常保存**，但状态设为 Disabled，`LastError` 设为 `"验证失败: <status>"`。
   - 结果中写入 `Error`。

   原因：此时令牌已经轮换，不保存就丢了。

**路由**（都需要 `Authorization: Bearer <admin token>`，用常量时间比较摘要）：

| 方法与路径 | 说明 |
|---|---|
| `GET /admin/api/overview` | 返回 `{stats, safe_mode, unpersisted, version}` |
| `GET /admin/api/accounts?state=&q=&offset=&limit=` | `limit` 不超过 200 |
| `POST /admin/api/accounts/import` | 请求体 `{text}` |
| `POST /admin/api/accounts/{id}/enable` | 启用 |
| `POST /admin/api/accounts/{id}/disable` | 停用 |
| `POST /admin/api/accounts/{id}/refresh` | 调用 `RefreshNow` |
| `PATCH /admin/api/accounts/{id}` | 修改 `name`、`concurrency` |
| `DELETE /admin/api/accounts/{id}` | 依次执行 `Store.DeleteAccount`、`Pool.Remove`、`Refresher.Forget` |
| `GET` / `POST` / `PATCH` / `DELETE` `/admin/api/members[/{id}]` | 只有 POST 的响应包含明文密钥 `key` |
| `GET /admin/api/usage?group_by=&from=&to=` | 用量查询 |
| `GET` / `PUT /admin/api/models` | `PUT` 整表替换后立即生效 |
| `GET` / `PUT /admin/api/upstream` | `PUT` 前先 `Validate`，通过后存入 settings 的 `upstream` 键，并立即生效。**反序列化必须以 `DefaultUpstream()` 为底**，不能解进零值 `Upstream{}`——否则请求里省略 `messages_url` 或 `quota_cooldown` 会被裁定 T1-c 的校验拒掉 |
| `POST /admin/api/refresh/resume` | 恢复续期 |
| `GET /admin/api/audit?limit=` | 审计日志 |
| `GET /metrics` | 需要管理员令牌。指标包括 `fp_accounts{state}`、`fp_inflight`、`fp_queue_waiting`、`fp_refresh_total{result}`、`fp_unpersisted_tokens`，以及 Task 8 的指标 |

所有写操作都要调用 `Store.Audit`。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestAdminAuthRequired` | 不带令牌或令牌错误时返回 401 |
  | `TestImportNewAccounts` | 导入 3 行令牌：池中有 3 个 Active 账号；每个身份的 `RefreshCount==1`；数据库里 `cred` 能用 `OpenCred` 解开 |
  | `TestImportDuplicateIdentityReplacesCred` | 对同一身份 `Issue` 两次并分别导入：池中仍是 1 个账号，`Replaced==true`，`CredVersion` 加 1；即使账号之前是 NeedsLogin，导入后也变为 Active |
  | `TestImportInvalidTokenNotAdded` | 导入已经用过的令牌：结果有 `Error`，池中数量不变 |
  | `TestImportProbeFailureKeepsAccountDisabled` | `ModelsURL` 返回 500：账号被保存，状态为 Disabled，`LastError` 以"验证失败"开头 |
  | `TestImportAuthJSON` | `{"access_token":..,"refresh_token":..}` 格式可以导入 |
  | `TestAccountsListPagination` | 池中有 1 万个账号，`limit=50&offset=100&state=active`：返回 50 条，`total` 正确，耗时少于 50ms |
  | `TestMemberSecretShownOnce` | POST 返回 `fpk_…`；后续 GET 中不含明文；数据库存的是摘要 |
  | `TestDeleteAccountWhileInFlight` | 账号被租用时 DELETE 返回 200；在途请求正常结束；之后 `Pool.Get` 找不到这个账号 |
  | `TestModelsReplaceLive` | `PUT` 之后，`/v1/models` 立即反映新列表 |
  | `TestUpstreamPutValidates` | 静态头里有 `Authorization` 时返回 400 |
  | `TestUsageGroupBy` | 写入用量后，按 member 汇总的结果与写入一致 |
  | `TestMetrics` | 不带管理员令牌返回 401；带令牌时响应中包含 `fp_accounts{state="active"}` |
  | `TestResume` | 在安全模式下调用 resume：`safe_mode` 变为 false，`Refresher.Paused()==false` |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/admin/`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/admin/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: admin api, importer, metrics"`

---

### Task 10: 管理台页面

**Files:**
- Create: `internal/admin/web/{index.html,app.js,style.css}`, `internal/admin/web.go`（用 `//go:embed web` 嵌入，挂在 `GET /`）
- Test: `internal/admin/web_test.go`

**Interfaces:**
- Consumes：Task 9 的全部管理 API
- Produces：`func WebHandler() http.Handler`

**页面结构：**
- 单页应用，顶部是标签栏：总览、账号、成员密钥、用量、模型映射、上游配置。
- 管理员令牌存在 `sessionStorage`。

**各标签页内容：**

| 标签页 | 内容 |
|---|---|
| 总览 | 各状态账号数、在途请求数、排队数、待保存令牌数 |
| 账号 | 表格，服务端分页，每页 50 条；可按状态筛选、搜索。每行可以启用、停用、续期、改并发、删除，并显示 `last_error`。导入用多行文本框，导入后逐行显示结果 |
| 成员密钥 | 创建、停用、删除，设置 RPM 和并发 |
| 用量 | 选择汇总维度和时间范围后显示表格 |
| 模型映射 | 可编辑的表格，提供"保存"按钮 |
| 上游配置 | JSON 编辑框，提供"校验并保存"按钮 |

**固定文案（必须逐字一致）：**

| 位置 | 文案 |
|---|---|
| 导入框上方 | `导入后请在原机器上退出 Droid 登录，该账号以后只归池子使用。` |
| 安全模式横幅（`safe_mode` 为真时显示在页面顶部） | `当前从备份启动，续期已暂停。确认旧实例已停止后，点击「恢复续期」。` |
| 创建成员密钥后的弹窗 | `密钥只显示这一次，请立即复制保存。` |
| 页面标题 | `Factory 账号池` |

- [ ] **Step 1: 写失败测试。** `TestWebServed`：`GET /` 返回 200，`Content-Type` 为 `text/html`，页面包含 `Factory 账号池`；`GET /app.js` 返回 200。
- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/admin/ -run Web`。预期结果：FAIL。
- [ ] **Step 3: 实现页面。**
- [ ] **Step 4: 运行测试，确认通过。** 预期结果：PASS。之后在 Task 11 完成后，用浏览器手工走一遍：导入、建密钥、改模型映射。
- [ ] **Step 5: 提交。** `git commit -m "feat: admin web console"`

---

### Task 11: 应用装配、优雅关闭、定时备份与恢复安全模式

**Files:**
- Create: `internal/app/app.go`, `cmd/factory-pool/main.go`
- Test: `internal/app/app_test.go`

**Interfaces:**
- Consumes：前面所有任务的产出
- Produces：

```go
func New(cfg config.Config, log *slog.Logger) (*App, error)
func (a *App) Handler() http.Handler // /v1/* → proxy；/admin/api/*、/metrics → admin；/healthz → {"ok":true}；/ → web
func (a *App) Run(ctx context.Context) error
func (a *App) SafeMode() bool
```

**`New` 的步骤：**
1. `store.Open(DataDir)`。它负责 `MkdirAll(DataDir)`，必须排在第 2 步之前：`vault.LoadOrCreateKey` 要求父目录已经存在。
2. 加载主密钥：设置了 `FP_MASTER_KEY` 就用它，否则用 `DataDir/master.key` 文件。
3. 加载管理员令牌：设置了 `FP_ADMIN_TOKEN` 就用它；否则读取 `DataDir/admin.token`，文件不存在时生成一个，权限 0600，并在日志里提示文件路径（不打印令牌本身）。内存中只保留摘要。
4. 读取上游配置：从 settings 的 `upstream` 键读取，没有就写入 `DefaultUpstream()`。**读到的 JSON 必须反序列化到 `DefaultUpstream()` 之上**，不能解进零值 `Upstream{}`，这样早期存下的、缺字段的配置仍能通过裁定 T1-c 的校验。
5. 加载模型映射和成员。
6. 加载账号：逐个 `OpenCred`，然后 `pool.Upsert`。解密失败的账号标记为 NeedsLogin，`LastError` 设为 `"凭据无法解密"`。
7. 如果 meta 中 `backup_snapshot=="1"`，进入安全模式：创建 `Refresher` 时传入 `Paused=true`。`Resume` 先 `SetMeta("backup_snapshot","")`，再调用 `Refresher.Resume()`。
8. 对每个账号调用 `refresher.Schedule`。
9. 接上回调：
   - `pool.Options.OnNeedsRefresh` → `refresher.Urgent`
   - `OnStateChange` → `store.SetAccountStateAsync`，从而把暂停到期时间和状态持久化
   - `QuotaCooldown` → 当前上游配置里的 `QuotaCooldown`

**`Run` 要启动的后台任务：**
- `pool.Run`
- `refresher.Run`
- 备份循环：`BackupDir` 非空时运行，文件名为 `pool-20061201-150405.db` 格式（UTC），只保留最新的 `BackupKeep` 份。
- 每天执行一次 `PurgeUsage(now − UsageRetention)`。
- HTTP 服务。

**关闭顺序：**
1. `server.Shutdown`，最多等 `ShutdownGrace`。
2. 停止续期器，等待在途的续期和写库完成。
3. `store.Close`。

`main.go` 只做三件事：`signal.NotifyContext(SIGINT, SIGTERM)`、`config.Load(os.Getenv)`、`app.New(...).Run`。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestStartup10kAccountsUnder1s` | 直接往库里写入 1 万行加密账号，`New` 耗时少于 1s |
  | `TestRestartKeepsRotatedTokens` | 用 mock 导入账号，强制续期，停止 App，再重新 `New`+`Run`，再强制续期一次：成功，没有出现 `invalid_grant` |
  | `TestFromBackupStartsPaused` | 对 `Backup` 生成的副本另起一个 App：`SafeMode()==true`；500ms 内续期次数为 0；`/v1/messages` 仍能用未过期的令牌正常完成；调用 resume 后续期恢复，meta 中的标记被清除 |
  | `TestGracefulShutdownDrainsStream` | 一个 1s 的流在第 200ms 时触发关闭，客户端完整收到 `message_stop` |
  | `TestHealthz` | `/healthz` 返回 200，且不需要鉴权 |
  | `TestAdminTokenFileCreated` | `admin.token` 文件存在，权限为 0600 |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/app/`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 全量测试和编译。** 命令：`go test -race ./... && go vet ./... && go build -o /tmp/factory-pool ./cmd/factory-pool`。预期结果：全部 PASS，编译成功。
- [ ] **Step 5: 本地手工冒烟。** 先运行 `FP_DATA_DIR=/tmp/fpdata /tmp/factory-pool &`，再执行 `curl -s 127.0.0.1:8080/healthz`，应返回 `{"ok":true}`。最后结束进程。
- [ ] **Step 6: 提交。** `git commit -m "feat: app wiring, graceful shutdown, backups, safe mode"`

---

### Task 12: Docker 部署与说明文档

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `compose.yaml`, `.env.example`, `README.md`, `.gitignore`（忽略 `data/`、`backup/`、`.env`、`.claude/settings.local.json`）

**镜像与部署要求：**
- **Dockerfile**：分两个阶段。
  - 构建阶段：用 `golang:1.27` 镜像，设置 `CGO_ENABLED=0`，执行 `go build -trimpath -ldflags="-s -w"`。
  - 运行阶段：`FROM scratch`，只复制可执行文件和 CA 证书。以 UID 65532 运行。设置 `FP_DATA_DIR=/data` 和 `FP_LISTEN=0.0.0.0:8080`。
- **compose.yaml**：
  - 端口：`"${FP_BIND:-127.0.0.1}:8080:8080"`
  - 卷：`fp-data:/data`；`${FP_BACKUP_HOST_DIR:-./backup}:/backup`，同时设置 `FP_BACKUP_DIR=/backup`
  - `restart: unless-stopped`
  - `stop_grace_period: 40s`
- **README**（中文）需要包含以下内容：
  - **启动。**
  - **读取管理员令牌：** 镜像基于 scratch，没有 shell，所以不能 exec 进容器读取。要从宿主机上数据卷里的 `admin.token` 文件读取，或者启动时用 `FP_ADMIN_TOKEN` 自己指定。
  - **接入账号**，并提醒导入后要在原机器上退出 Droid 登录。
  - **Claude Code 配置：** `export ANTHROPIC_BASE_URL=http://<内网地址>:8080`、`export ANTHROPIC_AUTH_TOKEN=fpk_...`。用 `ANTHROPIC_MODEL` 和 `ANTHROPIC_SMALL_FAST_MODEL` 指定模型别名，别名要和模型映射表一致。
  - **备份与恢复：**
    - `master.key` 必须和备份分开保存。
    - 恢复时，先把备份放到 `/data/pool.db`，再启动；启动后处于安全模式，需要手动恢复续期。
    - 令牌已经失效的账号，要批量重新导入。
  - **上游参数**：见 `docs/upstream.md`。

- [ ] **Step 1: 写文件。**
- [ ] **Step 2: 通过 Docker API 构建镜像。** 本机没有 docker CLI，所以直接调 Docker API：

  ```
  tar -C /home/node/factory-pool --exclude=.git --exclude=data -cf /tmp/fp-ctx.tar .
  curl -s --unix-socket /var/run/docker.sock -X POST -H 'Content-Type: application/x-tar' --data-binary @/tmp/fp-ctx.tar 'http://localhost/build?t=factory-pool:dev'
  ```

  预期结果：输出流的最后包含 `Successfully tagged factory-pool:dev`，并且没有 `errorDetail`。
- [ ] **Step 3: 运行容器并检查健康状态。**
  1. 通过 Docker API 创建容器：镜像 `factory-pool:dev`，端口绑定 `127.0.0.1:18080`。
  2. 启动容器。
  3. 执行 `curl -s 127.0.0.1:18080/healthz`，应返回 `{"ok":true}`。注意：curl 要在 Docker 宿主机的网络里执行，可以用一个临时的 curl 容器，或者让新容器加入当前容器所在的网络。
  4. 检查完后删除这个临时容器。
- [ ] **Step 4: 提交。** `git commit -m "build: docker image, compose, readme"`

---

### Task 13: 压测工具与性能验收（§6）

**Files:**
- Create: `cmd/loadtest/main.go`

**Interfaces:**
- Consumes：`mockupstream`、`app.New`、管理 API 的导入接口
- Produces：命令行工具，参数如下：
  - `-scenario current|saturate|storm|headroom|expiry`
  - `-accounts`
  - `-concurrency`
  - `-duration`
  - `-stream-ms`

  工具输出一行 JSON：`{ok, errors, status_529, p50_overhead_ms, p99_overhead_ms, peak_rss_mb, needs_login, refresh_backlog_peak}`。

**测量方法：**
- **网关自身耗时**：网关的 TTFB 减去 mock 的 `FirstByteDelay`。
- **峰值内存**：读取 `/proc/self/status` 中的 `VmHWM`。
- **续期积压**：每秒统计一次已到期但还没续期的账号数。

**各场景与验收标准：**

| 场景 | 参数 | 验收 |
|---|---|---|
| `current` | 300 个账号，150 并发，每条流 2s，持续 60s | `errors==0` 且 `status_529==0` |
| `saturate` | 50 个账号，cap 2，150 并发，每条流 2s，持续 60s | 没有 panic；`errors` 中只出现 529；`ok` 不少于理论吞吐（100 路 ÷ 2s × 60s ≈ 3000）的 90% |
| `storm` | 300 个账号，其中 30% 一直返回 429，150 并发 | `errors==0`；被 429 的账号处于 Cooling |
| `headroom` | 1 万个账号，500 并发，持续 120s | `p99_overhead_ms < 5`，`peak_rss_mb < 512` |
| `expiry` | 1 万个账号，mock 令牌 TTL 3m，`FP_REFRESH_RATE=100`，`FP_REFRESH_LEAD=1m`，持续 5 分钟 | `needs_login==0`，`refresh_backlog_peak < 200` |

- [ ] **Step 1: 实现压测工具。**
- [ ] **Step 2: 依次运行 5 个场景。** 命令：`go run ./cmd/loadtest -scenario <name>`。每个场景都要达到上表的验收标准。没达标就回到对应任务定位原因，修复后重新跑，不能放宽标准。
- [ ] **Step 3: 记录结果。** 把每个场景的输出写进 `docs/perf-2026-12.md`，注明机器配置和日期。
- [ ] **Step 4: 提交。** `git commit -m "test: load test tool and perf results"`

---

### Task 14: 管理台设备码登录（有条件执行）

**前提**：Task 15 的第 1 步核实到 Factory 当前的登录方式支持 RFC 8628 设备码流程，并且拿到了 `DeviceAuthURL`。核实结果是不支持时，跳过本任务，并在 `docs/upstream.md` 中注明"不支持设备码，只能导入"。

**Files:**
- Create: `internal/admin/login.go`
- Modify: `internal/admin/api.go`（注册路由）、`internal/admin/web/app.js`（账号页增加"登录新账号"按钮，`DeviceAuthURL` 为空时隐藏）
- Test: `internal/admin/login_test.go`

**Interfaces:**
- Consumes：Task 9 中 `Import` 内部"续期成功之后"那段处理逻辑。先把这段抽成 `func (a *API) adopt(ctx, ts refresh.TokenSet, name string, origToken string) ImportResult`，`Import` 和设备码登录共用它。
- Produces：

| 方法与路径 | 说明 |
|---|---|
| `POST /admin/api/login/start` | 返回 `{login_id, user_code, verification_uri, verification_uri_complete, expires_at}` |
| `GET /admin/api/login/{login_id}` | 返回 `{status: "pending"\|"done"\|"expired"\|"error", account_id?, error?}` |

**流程：**
1. 调用 start 时，按 `TokenFormat` 向 `DeviceAuthURL` 发 POST，请求体包含 `client_id`。
2. 后台协程按返回的 `interval` 轮询 `TokenURL`，`grant_type=urn:ietf:params:oauth:grant-type:device_code`。
   - 收到 `authorization_pending` 时继续轮询。
   - 收到 `slow_down` 时，轮询间隔加 5 秒。
3. 拿到令牌后调用 `adopt`。
4. 登录会话保存在内存里，10 分钟后过期。

- [ ] **Step 1: 写失败测试。**

  | 测试 | 断言 |
  |---|---|
  | `TestDeviceLoginFlow` | 调用 start，再调用 mock 的 `ApproveDevice(user_code,"u9")`，3 秒内 `status=="done"`，池中出现身份为 `u9` 的账号 |
  | `TestDeviceLoginRelogin` | `u9` 原本是 NeedsLogin，设备码登录后原账号变为 Active，没有新增账号 |

- [ ] **Step 2: 运行测试，确认失败。** 命令：`go test ./internal/admin/ -run Device`。预期结果：FAIL。
- [ ] **Step 3: 实现。**
- [ ] **Step 4: 运行测试，确认通过。** 命令：`go test -race ./internal/admin/`。预期结果：PASS。
- [ ] **Step 5: 提交。** `git commit -m "feat: device-code login in admin console"`

---

### Task 15: 核实上游参数，用真实账号做端到端验收

**Files:**
- Create: `docs/upstream.md`

- [ ] **Step 1: 核实上游参数，写进 `docs/upstream.md`。**

  需要按当前版本的 Droid 核实以下参数：
  - `MessagesURL`
  - `TokenURL`
  - `ClientID`
  - `TokenFormat`
  - `StaticHeaders`
  - `SystemPrefix`
  - `BetaAllowlist`
  - `ModelsURL`
  - `CountTokensURL`
  - `DeviceAuthURL`
  - 实际可用的 Claude 模型 ID

  每一项都要注明来源和核实日期。只记录配置参数，不记录任何账号凭据。

  另外核实 Factory 有没有查询额度的接口。如果有，记下接口和返回格式，另开任务实现 §5.4 的主动巡检。本计划只做被动感知和本地估计，管理台的"巡检"按钮对应的是续期加 `ModelsURL` 探测。按团队的分工，这一步交给"Grok｜外部资料核查"，或者由用户提供。
- [ ] **Step 2: 把参数配进系统。** 在管理台的"上游配置"里填入上一步核实的参数，在"模型映射"里配好主模型和小模型的别名。
- [ ] **Step 3: 导入一个真实账号。** 用户自己的一个账号，按设计要求由池子独占。导入后，到原来那台机器上退出 Droid 登录。
- [ ] **Step 4: 用 Claude Code 逐项验证。**

  | 项目 | 怎么验证 | 预期 |
  |---|---|---|
  | 流式对话 | 正常对话 | 回复正常输出 |
  | 工具调用 | 让它读取并修改一个临时文件 | 能完成 |
  | 思考模式 | 提一个需要深度思考的问题 | 能看到思考内容 |
  | 多轮对话 | 退出后用 `/resume` 继续之前的对话 | 能接上 |
  | 中途打断 | 回复过程中按 Esc | 管理台在途数归零，账号仍为 Active |
  | 切换模型 | 用 `/model` 切换 | 切换后的模型正常工作 |
  | 用量记录 | 打开管理台的用量页 | 能看到记录，tokens 数不为 0 |

- [ ] **Step 5: 验证续期链路。**
  1. 在管理台对这个账号执行"续期"。
  2. 重启容器。
  3. 再用 Claude Code 对话一次。

  预期：对话成功，账号状态为 Active。
- [ ] **Step 6: 检查日志里没有敏感内容。** 命令：`docker logs <容器> 2>&1 | grep -cE 'eyJ|fpk_|refresh_token'`。预期输出为 `0`。
- [ ] **Step 7: 提交。** `git commit -m "docs: verified upstream parameters"`
