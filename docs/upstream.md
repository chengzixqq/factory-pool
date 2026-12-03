# 上游参数（假设值，**未经核实**）

> ⚠️ **本文件里的值没有一个对照真实 Factory 流量验证过。**
>
> 来源是社区项目 [1e0n/droid2api](https://github.com/1e0n/droid2api) 的源码，加上
> Factory 官方的版本端点。droid2api 不是官方项目，它的值可能已经过时，也可能本来就
> 和当前版本的 Droid 不一致。
>
> 用途只有一个：等拿到真实 Factory 账号时**直接试**，对就留下、错就按抓包改。
> 不要把本文件当作事实依据，也不要在它被核实之前认为服务可以投入使用。
>
> 核实完成后，请把每一行的「核实」列改成实际结论，并删掉本警告块。

## 当前已写入线上的值

2026-12-03 已通过 `PUT /admin/api/upstream` 写入 node223 的实例。

| 字段 | 值 | 来源 | 核实 |
|---|---|---|---|
| `messages_url` | `https://api.factory.ai/api/llm/a/v1/messages` | droid2api `config.json` → `endpoint[anthropic].base_url` | ❌ |
| `token_url` | `https://api.workos.com/user_management/authenticate` | droid2api `auth.js` → `REFRESH_URL` | ❌ |
| `client_id` | `client_01HNM792M5G5G1A2THWPXKFMXB` | droid2api `auth.js` → `refreshApiKey()` 里的固定值 | ❌ |
| `token_format` | `form` | droid2api 用 `application/x-www-form-urlencoded` 发 `grant_type`/`refresh_token`/`client_id` | ❌ |
| `system_prefix` | `You are Droid, an AI software engineering agent built by Factory.\n\n` | droid2api `config.json` → `system_prefix` | ❌ |
| `beta_allowlist` | `interleaved-thinking-2025-05-14`、`fine-grained-tool-streaming-2025-05-14`、`fast-mode-2026-02-01` | 前两项为本项目原有默认；第三项来自 droid2api `request-anthropic.js` 的 `fastModeBeta` | ❌ |
| `quota_patterns` / `quota_cooldown` | `quota`/`usage limit`/`insufficient credit`、`1h` | 本项目原有默认，非 droid2api | ❌ |
| `models_url` | 空 | droid2api 没有 Factory 模型列表端点，它自己从 `config.json` 返回列表 | — |
| `count_tokens_url` | 空 | 未知。留空时本服务改为本地估算 | — |
| `device_auth_url` | 空 | 见下方「设备码登录」 | — |

`static_headers`（本服务对上游请求头是**白名单**，客户端的 `user-agent`、`x-stainless-*`
都不会转发，所以 Factory 需要的头必须全部写在这里）：

| 头 | 值 | 来源 | 核实 |
|---|---|---|---|
| `user-agent` | `factory-cli/1.25.0` | 版本号取自官方端点 `https://downloads.factory.ai/factory-cli/LATEST`（**这一项是实时真值**，2026-12-03 读取）；前缀来自 droid2api `user-agent-updater.js` | 版本号 ✅ / 是否必需 ❌ |
| `x-api-provider` | `anthropic` | droid2api `request-anthropic.js` | ❌ |
| `x-factory-client` | `cli` | 同上 | ❌ |
| `x-stainless-timeout` | `600` | 同上 | ❌ |

模型映射（9 条，`claude-*` 别名 → Factory 模型 ID），全部来自 droid2api `config.json`
的 `models[]` 和 `model_redirects`，**全部未核实**：

```
claude-opus-4-6            -> claude-opus-4-6              (列出)
claude-sonnet-4-6          -> claude-sonnet-4-6            (列出)
claude-opus-4-5            -> claude-opus-4-5-20251101     (列出)
claude-sonnet-4-5          -> claude-sonnet-4-5-20250929   (列出)
claude-haiku-4-5           -> claude-haiku-4-5-20251001    (列出)
claude-opus-4-5-20251101   -> claude-opus-4-5-20251101
claude-sonnet-4-5-20250929 -> claude-sonnet-4-5-20250929
claude-haiku-4-5-20251001  -> claude-haiku-4-5-20251001
claude-3-5-haiku-20241022  -> claude-haiku-4-5-20251001
```

## 已确认的机制（来自源码，不是猜的）

- **刷新令牌确实会轮换。** droid2api 每次刷新都把响应里的 `refresh_token` 覆盖保存，
  访问令牌有效期约 8 小时，它每 6 小时刷一次。这正是本项目反目标 #1 所针对的行为。
- **凭据位置**：`~/.factory/auth.json`，字段 `access_token` / `refresh_token`。
  较新的 Droid 可能改用 `~/.factory/auth.v2.loginkeychain`（AES-256-GCM 加密，
  密钥在 macOS Keychain 的 `Factory CLI` 服务下），旧文件作为回落。
- **Factory 网关要求请求以 Droid 的系统提示词开头**，并要求带 factory-cli 的
  User-Agent 和版本号——这是多个社区项目反复提到的同一件事，也是
  `system_prefix` 和 `user-agent` 必须配对的原因。
- **设备码登录存在**：Factory 走 WorkOS 的 RFC 8628 流程，浏览器在
  `auth.factory.ai/device` 批准。所以 Task 14 的前提成立，但具体的
  device_authorization 端点 URL 还不知道，`device_auth_url` 暂留空。

## 必须核实的开放问题

按风险排序。前两项可能需要改代码，不是改配置。

1. **`x-session-id` 和 `x-assistant-message-id` 本服务一个都不发。**
   droid2api 在客户端没带时会**为每个请求生成一个 UUID**。本服务的上游请求头是白名单，
   这两个头既不转发也不生成。如果 Factory 要求它们存在，请求会失败，而且**不能靠
   `static_headers` 修**——给全团队每个请求发同一个会话 ID 既不正确、又构成关联信号。
   真要补就得改代码（每请求生成，或从会话粘性的键派生）。
2. **`x-factory-org-id` 本服务不发。** droid2api 的 freewind 分支会从登录状态/JWT 里
   取组织 ID 发这个头。如果 Factory 对团队账号要求它，同样需要改代码（从续期响应的
   `organization_id` 取，本服务目前丢弃该字段）。
3. **系统提示词是 `\n\n` 还是 `\n`。** droid2api 的 `config.json` 用的是一行加一个空行
   （`\n\n`），但有社区 PR 指出 Droid 自己发的是一行加单个换行（`\n`）。当前写入的是
   `\n\n`。如果上游对提示词前缀做精确匹配，这一个字节就会决定成败。
4. **模型 ID 是否过时。** droid2api 的列表到 `claude-opus-4-6` / `claude-sonnet-4-6`
   为止，没有更新的 Claude 型号。需要确认 Factory 当前实际提供哪些 Claude 模型 ID。
5. **`x-stainless-*` 全套是否必需。** 当前只发了 `x-stainless-timeout`。如果真实请求
   返回 400/403，按顺序加上 droid2api 的那套默认值再试：
   ```
   x-stainless-arch: x64          x-stainless-lang: js
   x-stainless-os: MacOS          x-stainless-runtime: node
   x-stainless-runtime-version: v24.3.0
   x-stainless-package-version: 5.23.2
   x-stainless-retry-count: 0
   ```
   注意这些值描述的是 JS SDK 的运行环境，和本服务（Go）不符。只在确认 Factory 要求时才加。
6. **`models_url` 和 `count_tokens_url`**。前者留空会让导入账号时跳过模型列表校验
   （仍然会用一次真实续期来验证凭据）；后者留空会让 `count_tokens` 走本地估算。
7. **非流式首字节耗时**。如果 Factory 的非流式响应要等生成结束才发头，需要调高
   `FP_FIRST_BYTE_TIMEOUT`（当前 300s，流式与非流式共用这一预算）。
8. **真实流式响应是否总是发 `event: message_stop`**。如果不发，本服务会把每个成功的
   流记成 `upstream_error` 并冷却账号。

## 怎么核实

在一台装了 Droid 并登录过的机器上：

```sh
# 1. 看凭据和配置在哪
ls -la ~/.factory/
python3 -c "import json;d=json.load(open('$HOME/.factory/auth.json'));print(sorted(d))"

# 2. 抓一次真实请求（任选其一）
#    a) 用 mitmproxy 之类的中间代理
HTTPS_PROXY=http://127.0.0.1:8081 droid
#    b) 看 Droid 自己的调试日志
```

拿到抓包后，按上表逐行对照修正，并把「核实」列改成结论。**刷新令牌本身不要写进本文件**，
它直接粘到管理台的导入框里。

然后在本服务上验证这条链路：

```sh
A=http://108.186.246.131:8080
T=$(cat /var/lib/docker/volumes/factory-pool_fp-data/_data/admin.token)

# 导入一个账号（会先做一次真实续期做验证，这一步就能证明 token_url/client_id/token_format 对不对）
curl -s -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  -d '{"entries":[{"refresh_token":"<粘贴刷新令牌>"}]}' $A/admin/api/accounts/import

# 看账号是否 Active、续期计数是否增加
curl -s -H "Authorization: Bearer $T" "$A/admin/api/accounts?limit=5"
curl -s -H "Authorization: Bearer $T" $A/metrics | grep fp_refresh_total

# 建一个成员密钥，然后用 Claude Code 跑一次真实对话
curl -s -X POST -H "Authorization: Bearer $T" -H 'Content-Type: application/json' \
  -d '{"name":"test"}' $A/admin/api/members
```
