# 后续工作清单

本文件记录 `feat/factory-pool` 合并时**明确延后**的工作。来源是开发期间 15 个
任务的独立审阅结论；每一项都经过复核确认真实存在，但都不会丢失凭据或数据，
因此没有阻断合并。工作台账已删除，本文件是这些结论唯一的留存位置。

## 1. 必须有真实账号才能完成的任务

### Task 15 — 真实账号端到端验证（第一次部署的前置条件）

**核实 `docs/upstream.md`**。该文件已于 2026-12-03 按社区项目 droid2api 的源码
预填了一组**未经核实的假设值**，并已写入 node223 的实例，目的是拿到真实账号后直接试。
现在要做的是逐行核实并改掉错的，详见该文件的「必须核实的开放问题」一节（8 项）。
其中两项可能需要**改代码**而不是改配置：本服务对上游请求头是白名单，既不转发也不生成
`x-session-id` / `x-assistant-message-id`（droid2api 是每请求生成 UUID），也不发
`x-factory-org-id`（续期响应里的 `organization_id` 目前被丢弃）。

同时必须在真实流量上核实以下 6 项（开发期间无法验证）：

1. **真实 Factory 流式响应是否总是发送 `event: message_stop`。** 如果不发，
   每个成功的流都会被记为 `upstream_error` 并冷却账号。
2. **真实 Claude Code 请求体大小分布。** 性能包络在 ~200 KiB 与 ~400 KiB 之间
   越过 512 MiB 内存目标（见 `docs/perf-2026-12.md`）；需要知道真实分布落在哪里。
3. **非流式首字节耗时**：`curl -w '%{time_starttransfer} %{time_total}'`。
   若 Factory 的非流式响应要等生成结束才发头，需要调高 `FP_FIRST_BYTE_TIMEOUT`
   默认值（当前 300s，流式与非流式共用这一预算）。
4. **`metadata.user_id` 的实际 JSON 形状**，以及真实抓包里是否还有其他能识别
   成员或设备的请求体字段（规范要求一并剥离，目前只剥离 `user_id`）。
5. **`ANTHROPIC_SMALL_FAST_MODEL` 还是 `ANTHROPIC_DEFAULT_HAIKU_MODEL`** ——
   确认当前版本 Claude Code 实际使用哪个环境变量名。
6. **`FP_REFRESH_RATE` 必须随池子规模伸缩**（规则：`账号数 / 速率 < 提前量`）。
   已写入 README 与性能文档，需要在真实部署上确认取值。

### Task 14 — 管理台内设备码登录（条件任务）

仅当 Task 15 证实 Factory 官方登录支持 RFC 8628 设备码流程时才实现；不支持就
只保留导入方式。注意：mock 的 `RefreshCount` 现在也会统计设备码兑换，Task 14
的断言会因此差一。

### 管理台浏览器走查（9 项，本环境无浏览器，部署后由人工执行）

1. 50 行列表翻到底部时，刷新失败的提示是否仍然可见（`#notice` 的 sticky 行为）。
2. 提示出现时视口是否跳动。
3. 列表重载本身失败时，`#notice` 与 `#accounts-status` 是否都显示。
4. 用量页「按成员」首列是否与成员页显示一致（名称（前缀），已删除成员回落到 ID）。
5. 用量页「按账号」超过 200 条时的「共 M 条，仅显示前 N 条」提示。
6. 管理员令牌是否只出现在 Network 面板的 `Authorization` 头里，不出现在 URL 或页面上。
7. 行内操作（停用/删除/续期/巡检）失败后列表是否重载、状态与原因是否刷新。
8. 导入结果列表在连接中断后的表现。
9. 400/409 响应的服务端具体文案是否展示给管理员（而不是通用 HTTP 错误文案）。

## 2. 延后的跨模块 Important（第二个里程碑）

均为真实缺陷，各自需要独立测试，不涉及凭据或数据丢失：

1. **失败转移耗尽后，最后一个上游状态被 529 覆盖。** 客户端看到 529 而不是真实原因。
2. **并发结果会缩短一个显式冷却。** 一个后到的结果可以把 `Retry-After` 指定的
   冷却时间改短。
3. **等待者窗口导致的停顿。** `serveHead` 只跳过前 8 个等待者，排队形态特殊时
   仍可能让后来的请求等满 `QueueWait`。
4. **紧急续期通知在请求路径上做堆操作。** `OnNeedsRefresh` 同步触发。
5. **错误体读取失败会覆盖分类结果。** 读 body 出错时的分类不如状态码可靠。
6. **SSE 首帧检测**可以更严格（目前靠已写字节数判断是否还能换号）。
7. **流在一行中间被切断**时仍会输出一个截断的 JSON 帧。
8. **会话 ID 的 JSON 归一化**：不同形状的 session 字段会算作不同会话，降低粘性命中率。
9. **静态请求头校验**不足：错误的 `static_headers` 可能让大量账号被标记 401/403。

## 3. 延后的运维类 Important

1. 导入失败文案可以区分「令牌已被消费，需要重新登录」与「可安全重投」。
2. 启动重放的错误分支缺少测试。
3. `http.Server` 未设置 `ReadHeaderTimeout` / `IdleTimeout`。
4. **在线备份是否阻塞写协程**：需要约 100 万行用量数据才能观察，适合在 Task 15
   的真实流量上做。
5. **compose 没有健康检查**（2026-12-03 部署时发现）。镜像是 `FROM scratch`，没有
   shell 也没有 curl，所以容器级 healthcheck 需要先给二进制加一个自检开关
   （例如 `factory-pool -healthcheck`，自己请求 `/healthz` 后按结果退出）。补上之后
   `restart: unless-stopped` 才能重启「进程活着但卡死」的实例，nginx 前置也才能用
   `depends_on: service_healthy`。同宿主机的 devin-pool 有健康检查，可作参照。
6. **对团队暴露的方式尚未决定**（2026-12-03 部署时发现）。服务当前只绑
   `127.0.0.1:8080`。同宿主机的 devin-pool 用一个独立的 `compose.ip.yaml` 覆盖文件
   把回环端口 reset 掉，再挂一个 nginx TLS 前置绑公网 IP，容器 `read_only` +
   `cap_drop: ALL` + `no-new-privileges`。照搬这个形态时**必须在 nginx 里拦掉
   `/admin/` 和 `/`**，否则管理台会跟着上公网——规范明确禁止这一点。

## 4. 已知必须接受的行为（不是缺陷，但要知道）

- **因上游 401/403 被标记「需重新登录」的账号只能重新导入恢复。** 手动续期和
  停用→启用都不会清除它（后者是故意关掉的，否则会掩盖真实故障状态）。首次配置
  期间 `static_headers` 配错可能一次标记很多账号。
- **性能目标有包络**：`p99 < 5ms` 与 `RSS < 512MB` 只在小请求体下成立；重启场景
  的好数字只在 300/s 续期速率和最宽松的时间点成立；100/s 第二轮稳态仍未验证。
  详见 `docs/perf-2026-12.md`。
- **`unpersisted > 0` 时不要重启**（README 已记录，`spill_failed` 指标可观测）。

## 5. 延后的 Minor（110 项，按任务分组，原文保留）

- Task 1: minor (deferred): no positive env-override test — all 21 vars are
  only tested for defaults/rejection. Reviewer manually verified the current
  mapping has no swap, so this is regression protection only.
- Task 1: minor (deferred): `FP_MASTER_KEY` validation has zero tests.
- Task 1: minor (deferred): `vault.New` 32-byte check has no test.
- Task 1: minor (deferred): no concurrent-`LoadOrCreateKey` test (two
  processes racing to publish the master key).
- Task 1: minor (deferred): no test for an existing `master.key` of the wrong
  length. Together these are the 75% vault coverage gap.
- Task 1: minor (deferred): no parent-dir fsync after `Link` — narrow
  power-loss window could lose the master key's directory entry.
- Task 1: minor (deferred): `config_test.go:33` failure message lacks
  got/want.
- Task 1: minor (deferred): the `Validate` URL test covers only `token_url`,
  not the other four URLs.
- Task 1: minor (deferred): that test mutates one shared var instead of being
  table-driven.
- Task 1: minor (deferred): killed process leaves `.master-key-*` temp files.
- Task 1: minor (deferred): inherited RED evidence proves tests-before-impl
  but not that each assertion can fail; the 16×4 matrix was grown after RED.
- Task 1: minor (deferred, from re-review): `upstream.go:38` error text
  duplicates the `upstream.go:52` format string; no dedicated case for a
  non-empty but non-absolute `MessagesURL`.

- Task 2: minor (deferred): per-item fallback cannot distinguish whole-DB
  failure from a single poisoned row; under an external writer holding the
  lock, a 256-item batch can cost 256×5s of `busy_timeout` and stalls the
  writer. Consider aborting the per-item phase on `BeginTx` failure or N
  consecutive identical errors.
- Task 2: minor (deferred): `Close`'s final drain attempts each batch once;
  no bounded retry.
- Task 2: minor (deferred): no fsync of the parent dir after backup rename.
- Task 2: minor (deferred): `markSnapshot` opens the copy with WAL, leaving
  `.tmp-wal`/`.tmp-shm`; `journal_mode(DELETE)` for the copy would avoid it.
- Task 2: minor (deferred): `store_test.go` probes internal lock state via
  `s.mu.TryLock()` and assumes 255 enqueues finish within 200ms — possible
  flake under heavy CI load.
- Task 2: minor (deferred): no direct test that the 256-item threshold
  triggers a commit; no test that `Backup` includes queued async writes.
- Task 2: minor (deferred): `lock.go` uses `syscall.Flock` with no build
  tag — Unix-only compile.
- Task 2: minor (deferred): `MkdirAll` does not tighten perms on a
  pre-existing data dir.

- Task 2: minor (deferred): "close window" is defined by which select branch
  wins, not by whether `stop` is closed — a 256-item batch filled after stop
  could flush as non-final (probability ≤ 2^-(256-k)); `drain(true)` still
  errors if anything remains.
- Task 2: minor (deferred): the steady-state `Close()==nil` assertion covers
  the enqueue-drop path only; add one to
  `TestSaveCredSurvivesAsyncWriteFailure` for the flush-failure path.
- Task 2: minor (deferred, **no longer applicable**): stale text in
  `task-2-report.md` — the report lived in the deleted workspace.
- Task 2: minor (deferred, **no longer applicable**): the "17 top-level tests"
  count (actually 19) in the same deleted report.

- Task 3: minor (deferred): notification backlog is unbounded in theory
  (`account.go:304` list has no cap). Compatible with best-effort
  persistence and Task 11's non-blocking callback; could collapse to
  latest-per-account (bounded by account count) at the cost of the brief's
  literal "每次状态变化都调用".
- Task 3: minor (deferred): a later Outcome unconditionally shortens an
  existing cooldown (`cooldown.go:88-100`) — a sibling's network error can
  cut a 1h quota cooldown to 10s. Self-heals at the cost of one failed
  request.
- Task 3: minor (deferred): `expiring` flag is not reset via defer; a panic
  in the `cooldown.go:131` callback disables cooldown expiry permanently.
- Task 3: minor (deferred): stale accounts are invisible in `Stats` (counted
  Active) and `OnNeedsRefresh` fires only once on transition — **carry to
  Task 5**: if the refresher drops that urgent refresh without either
  `UpdateToken` or `MarkNeedsLogin`, the account becomes permanently
  unschedulable.
- Task 3: minor (deferred): `SetDisabled(false)` unconditionally restores
  Active and clears LastError, so disable→enable launders NeedsLogin.
- Task 3: minor (deferred): the 8-sample budget can cascade into queueing
  when a batch of imported accounts expires simultaneously.
- Task 3: minor (deferred): benchmark does not exercise the sticky path or
  queue handoff (`bench_test.go:23` passes an empty sticky key).
- Task 3: minor (deferred): `OnNeedsRefresh` is called synchronously on the
  request goroutine but `Options` documents no must-not-block contract.
- Task 3: minor (deferred): `TestDisableWhileLeased` also tests List
  pagination, identity index and SetCap.
- Task 3: minor (deferred, **no longer applicable**): superseded behaviour
  descriptions in `task-3-report.md` — the report lived in the deleted
  workspace.

- Task 4: minor (deferred): device-code expiry branch is unreachable through
  the mock's API (600s hardcoded, no shortening hook) — no false-pass risk,
  but device-login expiry can't be tested until Task 14 adds a hook.
- Task 4: minor (deferred): JWT `exp` floors while `expires_in` truncates, so
  a token can live up to 1s less than its TTL; sub-second TTLs flake.
- Task 4: minor (deferred): `DropAfterRotate`, JWT payload, `Canceled` and
  concurrency are only covered by a now-deleted ad-hoc program; the
  reviewer's suggested `DropAfterRotate` test should be made permanent.
- Task 4: minor (deferred): `Close()` marks all in-flight requests Canceled,
  so Task 8 must read `Requests()` before `Close` and only assert on
  genuinely hung streams.
- Task 4: minor (deferred): `Requests()` deep-copies the whole log under the
  global lock with no cap — O(N²) if a load test polls it.
- Task 4: minor (deferred): JWT third segment is empty; a parser requiring
  three non-empty segments would reject mock tokens (visible failure, not a
  false pass).
- Task 4: minor (deferred): 401 body is `{"error":"unauthorized"}`, not the
  Anthropic error shape.
- Task 4: minor (deferred, cross-task): the mock cannot drop a connection
  BEFORE rotating, so Task 5's `TestUncertainRetrySucceeds` needs an injected
  `RoundTripper` instead.

- Task 5: minor (deferred, N2): the 30s bound covers only the pending-retry
  phase; `r.wg.Wait()` and an in-flight first `SaveCred` use
  `context.Background()`, and store's `onWriter` stops honoring ctx once
  accepted. Bounded when writes *error*, unbounded when they *hang*. **Task
  11 must not assume `Run` returns within 30s.**
- Task 5: minor (deferred, N3): `spill` failure only logs; since the spill
  dir and the DB share `DataDir`, a full/read-only volume fails both, and
  the shutdown log does not distinguish "safe on disk" from "nowhere".
- Task 5: minor (deferred, N4): empty `DataDir` silently defaults to
  `./data`; **Task 11 must pass it explicitly** or a crash could lose spills
  written to the working dir while replay scans the configured dir.
- Task 5: minor (deferred, N5): 4 extra fsyncs per rotation on the happy
  path, and the pending file is rewritten unconditionally every 5s — may
  matter for Task 13's `expiry` scenario at 100/s on slow disks.
- Task 5: minor (deferred, N6): uncertain-result retry is now gated by B4
  and `stop`, so a first attempt that did rotate may end up reported as
  "refresh token invalid" rather than "uncertain".
- Task 5: minor (deferred, N7): `RefreshCount` now also counts device-code
  redemptions — **carry to Task 14**, whose assertions would be off by one.
- Task 4/5: minor (deferred): spill records omit `previous`, which the online
  path uses to detect "a competing write preserved a consumed token"; replay
  after restart cannot make that call. **Carry to Task 11**: consider adding
  a digest of the old refresh token before the format is frozen.
- Task 5: minor (deferred): `markLogin` still reaches `PatchAccount` via an
  implicit type assertion (`refresher.go:637`), same class as B5.
- Task 5: minor (deferred): the `removeSpill` real-I/O-failure branch still
  has no test (only the invalid-ID branch does).
- Task 5: minor (deferred): IDs that pass validation but cannot create a
  file (>255 bytes, or containing NUL) still hit the original pin-forever
  chain — closed in practice by Ruling T5-g, not by code.
- Task 5: minor (deferred): the only signal that an account has no disk
  protection is a per-rotation ERROR log that discards `err` and is not
  pinned by any test.
- Task 5: minor (deferred): IDs starting with `.pending-` would collide with
  the temp-file prefix and Task 11's cleanup rule (also closed by T5-g).
- Task 5: minor (deferred): 14 further minors from the review (no test pins
  the post-success re-schedule; `Urgent` not at heap top when overdue items
  exist; `retryPending` delete misses the `entries[id]==e` guard; the
  `invalid sealed rotation` branch discards instead of pending; pending
  retry logs one ERROR per account per 5s; `jwt.go:25` fails the whole parse
  on a non-integer `exp`; `oauth.go:121` accepts `expires_in: 0`; `rotate`
  reads credentials before the rate-limit wait; multi-condition `t.Fatal`s
  without got/want; `TestStartupSpread` never starts `Run` so its "0
  refreshes" assertion is vacuous; the log-leak test only excludes the old
  refresh token; `SealCred`/`OpenCred` live in `jwt.go`).

- Task 6: minor (deferred): `system: ""` plus a configured prefix emits an
  empty `text` block, which the Anthropic API rejects — a request that would
  have succeeded becomes an upstream 400. Confirmed in code at
  `rewrite.go:106-108`. Fix is ~2 lines (emit only the prefix block when the
  string is empty). Fails loudly, rare input, so not blocking.
- Task 6: minor (deferred): **efficiency, flag for Task 13** —
  `rewrite.go:129` grows the output buffer from 1 byte; with bodies up to
  32MB that is ~25 realloc+copy cycles on every request. Pre-size from the
  input length.
- Task 6: minor (deferred): newer Claude Code sends `user_id` as a JSON
  string containing a `session_id` key, so the metadata fallback yields a
  fragment like `id":"<uuid>"}`. Still unique and stable per session, so
  stickiness works, but only by luck. **Verify against a real capture in
  Task 15** before relying on the fallback.
- Task 6: minor (deferred): the byte-preservation test runs only with no
  prefix and no `user_id`; add a case where both transforms are active.
- Task 6: minor (deferred): the header test checks only that specific
  headers are absent; assert the exact output key set to pin the allowlist.
- Task 6: minor (deferred): the self-added 400 branches (including
  non-object `metadata`, which matters for identity protection) have no
  tests.
- Task 6: minor (deferred): the unknown-model error echoes the client's
  `model` with no length cap — **Task 8 must not log
  `RequestError.Message` verbatim.**
- Task 6: minor (deferred): `StaticHeaders` keys differing only in case
  resolve non-deterministically (map iteration); `config/upstream.go:58`
  does not reject that.
- Task 6: minor (deferred): test failure messages lack got/want.
- Task 6: minor (deferred): several conditions are merged into one `t.Fatal`,
  so a failure doesn't say which one broke.
- Task 7: minor (deferred): `PeekFirstEvent` discards consumed bytes on
  failure and its over-limit error is not a sentinel, so Task 8 cannot
  distinguish it with `errors.Is`.
- Task 7: minor (deferred): a first frame that is blank or comment-only
  yields `Name==""`, so Task 8 would miss an "first event is error"
  failover opportunity.
- Task 7: minor (deferred): single lines are capped at 1MB but the number of
  `data:` lines per frame is not, so `frame.data` can grow unbounded if
  upstream never sends a blank line.
- Task 7: minor (deferred): event identification depends entirely on the
  `event:` line; a frame carrying only `data: {"type":...}` is neither
  metered nor sets `SawStop`.
- Task 7: minor (deferred): a malformed `error` frame leaves `ErrType`
  empty, hiding that an error event occurred.
- Task 7: minor (deferred): a writer without flush support is silently
  accepted, so a future middleware losing `Flush`/`Unwrap` would degrade
  streaming to buffering with no signal.
- Task 7: minor (deferred): doc comments should state that `src` must not be
  read after a non-nil return, that `prefix` is also fed to the `Meter`, and
  that non-EOF read errors pass through (a 4th return class beyond the brief).
- Task 7: minor (deferred): byte-at-a-time equivalence covers only the
  default LF stream; no CRLF, multi-line `data`, or oversized-line variants.
  Also untested: upstream non-EOF error passthrough, `Write`/`Flush`
  returning errors, `PeekFirstEvent`'s EOF path.
- Task 7: minor (deferred): no case pins the RE-arm after a write — i.e.
  "data, then upstream goes silent". The three existing cases would all
  still pass if the reset after `forward` were dropped. Reviewer's
  deterministic suggestion: slow write 150ms, upstream sends "a" then stays
  silent 200ms, assert `n=1`, `ErrIdleTimeout`, elapsed exactly 250ms.
- Task 7: minor (deferred): the new test's failure on the OLD code is
  technically scheduling-dependent (it needs `select` to pick the read twice
  in a row); it did fail on both the implementer's and the controller's runs.
- Task 7: minor (deferred): the prefix-before-timer ordering is not pinned by
  a test (the new case passes `prefix=nil`).
- Task 8: minor (deferred): a stream cut MID-LINE still emits one truncated
  JSON event before the clean error frame, so a strict per-frame parser
  errors on that frame first. Not a regression (it errored before too);
  rooting it out needs Pump to forward on frame boundaries.
- Task 8: minor (deferred): `"upstream success"` at `handler.go:304`/`:332`
  is dead — `cooldown.go:80-84` returns early for `OK` and never writes
  `LastError`.
- Task 8: minor (deferred): **a recovered account keeps its stale reason** —
  cooldown expiry (`cooldown.go:142`), a successful report, and
  `UpdateToken` all leave `LastError` intact, so a healthy Active account
  will display `upstream 429` indefinitely. **Task 9's admin UI must show
  `last_error` alongside state, or clear it on success.**
- Task 8: minor (deferred): **`memberID == ""` guard is ID-shape-dependent** —
  `members.id` is TEXT NOT NULL but allows the empty string, so Task 9's
  member creation MUST generate non-empty IDs or that member's usage is
  silently dropped. A separate "authenticated" bool would be sturdier.
- Task 8: minor (deferred): the non-stream timeout test uses a fake
  transport whose pipe closes on ctx cancel; no real-socket coverage that
  `http.Transport` unblocks a body read on cancel.
- Task 8: minor (deferred): test logs live in a non-persistent `/tmp` dir;
  copy into `.superpowers/sdd/` if they need to survive.
- Task 8: minor (deferred): 20 further minors from review 1 (RPM counts
  models/count_tokens; `Set-Cookie` passthrough; no cap on explicit
  `Retry-After`; unbounded sticky-key length; metrics `# TYPE` grouping; no
  callback counter so Task 9's `fp_refresh_total` must be a gauge or
  manually accumulated; `TestFailoverUsesFreshMeter` never feeds the first
  Meter; busy-wait poll in the cancel test; near-vacuous fake-clock
  deadlines; no empty-SessionID stickiness assertion; `attempt` is 115 lines
  with 3 similar blocks; unreachable assignment at `handler.go:277`;
  `Deps.Log` unused so the chain emits no operational logs).

- Task 9: minor (deferred): a storage-probe/canary before dispatch would cut
  the disk-already-full loss from ~4 to 0/1 (reviewer's收敛 proposal).
- Task 9: minor (deferred): `persistCtx`'s 30s starts before waiting on
  `writeMu`, so a slow store can burn the budget queueing.
- Task 9: minor (deferred): post-send 502/504 are classed as definite
  failures though the token may already be consumed; the importer also has
  no 2s uncertain-retry like the refresher.
- Task 9: minor (deferred): `InsertAccount` succeeding but publish failing
  leaves a row with no pool identity; later same-identity imports hit
  `UNIQUE(identity)` and burn a token each until restart.
- Task 9: minor (deferred): import's 30s rotate ctx may undercut a larger
  `OAuth.HTTP` timeout if Task 11 configures one.
- Task 9: minor (deferred, from review 1): 13 others (re-import error
  semantics on publish failure, audit fidelity — pre-handler, empty target,
  fixed actor, duplicate records for HTTP import; `adopt` holds `writeMu`
  across synchronous SQLite round-trips while the list endpoint shares it;
  `_total` suffix on GaugeFunc; probe omits StaticHeaders; bare-token lines
  have no shape constraint; `refreshAccount` returns 502 where 409 fits).

- Task 9: minor (deferred): `:241`/`:251` ("保存账号状态失败" / "核验账号凭据
  失败") still don't state token status, unlike the four messages just fixed.
- Task 9: minor (deferred): the amplified "disconnect during rotation" path
  has no dedicated Active assertion (covered transitively by the
  unconditional `WithoutCancel` at `:187`).
- Task 9: minor (deferred, Task 11 wiring): `api.go:68`'s 30s default
  applies only when `Deps.HTTP` is nil or has `Timeout==0`; passing a client
  with its own non-zero timeout changes the probe bound.
  `proxy.NewUpstreamClient` sets no `Timeout`, so it is safe to pass.

- Task 10: minor (deferred → folded into Task 11): a `/members` failure
  fails the whole member-usage view instead of falling back to IDs.
- Task 10: minor (deferred): after a failed row action the page jumps back
  near the top (the table collapses to one "加载中…" row), and the error
  message doesn't name the account.
- Task 10: minor (deferred): the sticky notice has no dismiss control.
- Task 10: minor (deferred): member-page `change()` still doesn't reload on
  failure, so a row deleted elsewhere lingers until manual refresh.
- Task 10: minor (deferred): account-usage shows only the top 200 by request
  count — an account with few requests but many errors is invisible, and
  there's no alternate sort or search.
- Task 11: minor (deferred): the daily purge ticker first fires 24h after
  start, so a service restarted more often than daily never purges usage
  detail — unbounded growth. Run one purge synchronously at startup.
- Task 11: minor (deferred): `VACUUM INTO` runs on the single writer
  goroutine, so a large backup stalls all synchronous writes and can
  overflow the 8192 async queue. **Suggested experiment for Task 13:** load
  ~1M usage rows, trigger a backup under `/v1/messages` load, watch
  `fp_store_async_dropped_total` and refresh P99.
- Task 11: minor (deferred): crash-orphaned `pool-*.db.tmp` files are never
  cleaned by the retention loop.
- Task 11: minor (deferred): no `ReadHeaderTimeout`/`IdleTimeout` on the
  server — **upgrade to Important if the listen address is ever exposed
  beyond loopback** (Task 12 binds 0.0.0.0 inside the container).
- Task 11: minor (deferred): a normal shutdown can exit 1 because
  `store.Close`'s "discarded async writes" error is returned, which
  systemd + `Restart=on-failure` would treat as a crash.
- Task 11: minor (deferred): the replay record format is duplicated between
  `app.go:297-302` and `refresh/pending.go:12-17`; field drift wouldn't fail
  to compile.
- Task 11: minor (deferred): replay errors don't include the file path.
- Task 11: minor (deferred): same-generation replay prefers the DB, which
  discards the spill file's token if the DB's generation happens to be a
  preserved-consumed one (no `previous` field to tell).
- Task 11: minor (deferred): no tests for `net.Listen` failure, forced
  `Close` after grace expiry, safe-mode across restart, or the callback
  chain end to end.

- Task 11: minor (deferred): a successful rotation never clears
  `NeedsLogin`, so a row already poisoned by the pre-fix behaviour has no
  self-healing path. Not reachable in practice — this project has never been
  deployed, so no poisoned rows exist — but worth noting if the recovery
  story is ever documented.

- Task 11: minor (deferred): the new test discards `RefreshNow`'s return, so
  "must return a non-nil error" isn't pinned — an implementation returning
  nil would still pass and the console would show "账号续期完成。"
- Task 11: minor (deferred): a permanent error rides the transient backoff
  branch — the queue entry never dequeues, `e.urgent` is never cleared, and
  there is no log or counter, so an operator can't see why from the logs.
  Self-heals on re-import. Consider treating it as terminal in `finish`
  (dequeue, clear urgent/backoff, no `markLogin`) plus one Warn.
- Task 11: minor (deferred): the 502 can't distinguish "local credential
  unavailable" from "upstream failed"; exporting `errNoRefreshToken` and
  mapping it to 409 with clear copy would help.

- Task 12: minor (deferred): `COMPOSE_PROJECT_NAME` is only exported in one
  terminal; a later command in a fresh shell falls back to the old project
  (reads the old volume's `admin.token`, or starts the old-volume instance —
  which has no `backup_snapshot` marker and so would refresh alongside the
  new one). Recommend writing it into the target `.env`.
- Task 12: minor (deferred): no command given to look up the old project
  name, and `docker compose stop` with a wrong `-p` fails silently.
- Task 12: minor (deferred): the restore command block doesn't short-circuit
  when pasted into an interactive shell, so a failed step still runs
  `up -d`.
- Task 12: minor (deferred): the relationship between `FP_SHUTDOWN_GRACE`
  and `stop_grace_period` is explained but not given as a rule, and
  `FP_SHUTDOWN_GRACE` isn't passed through in `compose.yaml`.
- Task 12: minor (deferred, out of scope): the import probe has no timeout of
  its own (bounded only by the 300s first-byte timeout), so a hung probe
  during shutdown could exceed even 100s. Only reachable when `models_url`
  is configured.
