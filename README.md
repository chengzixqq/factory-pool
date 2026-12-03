# Factory 账号池

在内网集中管理 Factory 账号、续期令牌和分配成员密钥，供团队通过 Claude Code 使用。

## 部署与启动

在 Linux Docker 宿主机上使用 Docker Compose v2，从仓库根目录执行。首次部署时创建 `.env`，已有 `.env` 时直接编辑。

```sh
install -m 0600 .env.example .env
```

容器内监听 `0.0.0.0:8080`，HTTP 服务未设置 `ReadHeaderTimeout` 和 `IdleTimeout`。必须通过 Compose 端口绑定限制访问范围。`FP_BIND` 默认是 `127.0.0.1`，仅宿主机可访问。团队需从其他机器访问时，将它改为宿主机的内网 IPv4 地址，并通过防火墙限制来源。不要直接暴露到公网。

Docker 发布的端口流量不经过 ufw 的 `INPUT` 链，来源限制规则应写在 `DOCKER-USER` 链。

启动前创建备份目录，让容器的 UID/GID `65532:65532` 可写。若修改了 `FP_BACKUP_HOST_DIR`，将下面的 `./backup` 换成实际路径。

```sh
sudo install -d -m 0700 -o 65532 -g 65532 ./backup
docker compose up -d --build
curl -fsS http://127.0.0.1:8080/healthz
```

健康检查应返回 `{"ok":true}`。若修改了 `FP_BIND`，使用配置的内网地址检查。管理台位于同一地址的 `/`。

## 读取管理员令牌

可以在首次启动前将 `.env` 中的 `FP_ADMIN_TOKEN` 设为自行生成的高强度令牌。留空时，服务读取数据卷中的 `admin.token`，文件不存在时会生成。

镜像基于 `scratch`，没有 shell 或 `cat`。使用自动生成的令牌时，在 Docker 宿主机上定位 `/data` 对应的数据卷目录并读取文件。

```sh
container_id="$(docker compose ps --all --quiet factory-pool)"
data_dir="$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}' "${container_id:?未找到服务容器}")"
sudo cat -- "${data_dir:?未找到数据卷挂载}/admin.token"
```

## 接入账号

1. 用管理员令牌登录管理台。首次导入前，先收集下方「上游参数」所列的实际值，在「上游配置」中设置续期参数。`token_url` 默认为空。拿到并配置这些参数之前，导入账号显示「续期验证失败」是预期行为。
2. 在「账号」→「导入账号」中粘贴 Droid 登录后的刷新令牌，每行一条。也可以直接粘贴含 `refresh_token` 字段的整个 `auth.json` 对象，或由这类对象组成的 JSON 数组，单次最多 500 条。
3. 逐行核对导入结果。**导入成功后，在原机器上退出 Droid 登录。该账号以后只归池子使用。**

## Claude Code 配置

在管理台的「成员密钥」中创建密钥并保存显示的 `fpk_` 令牌。在「模型映射」中配置主模型和快速模型的别名及对应的上游模型 ID。

在运行 Claude Code 的终端设置以下变量。替换地址、成员密钥和模型别名。两个别名必须与管理台的模型映射一致。

```sh
export ANTHROPIC_BASE_URL='http://<内网地址>:8080'
export ANTHROPIC_AUTH_TOKEN='fpk_...'
export ANTHROPIC_MODEL='pool-main'
export ANTHROPIC_SMALL_FAST_MODEL='pool-fast'
```

## 备份与恢复

Compose 将 `FP_BACKUP_DIR` 设为 `/backup`。服务默认每 15 分钟生成一个 SQLite 快照，保留最近 96 份，文件名为 `pool-YYYYMMDD-HHMMSS.db`（UTC），写到宿主机的 `FP_BACKUP_HOST_DIR`（默认 `./backup`）。备份应放到**另一块盘或另一台机器**，可将 `FP_BACKUP_HOST_DIR` 指向另一块盘的目录，或将快照复制到另一台机器。

**从数据卷取出 `master.key` 并与数据库备份分开保存。** 它是 32 字节的二进制文件，需按文件复制，不能当文本复制粘贴。恢复账号凭据时需要备份对应的原始密钥。备份失败时只记录 `database backup or retention failed` 日志，首次启动 15 分钟后应确认备份目录里已有快照文件。间隔和保留份数可用 `FP_BACKUP_INTERVAL`、`FP_BACKUP_KEEP` 调整（已在 compose 与 `.env.example` 中给出）；只在 shell 里 `export` 这两个变量不会生效，必须写进 `.env` 或 compose 的 `environment`。

1. 在旧宿主机查找项目名，然后在旧项目目录核对目标项目的容器。将 `<旧项目名>` 替换为 `docker compose ls --all` 显示的实际项目名。

   ```sh
   docker compose ls --all
   docker compose -p '<旧项目名>' ps --all
   ```

   确认目标容器后停止服务，并检查服务标签下没有任何运行中的容器。检查结果必须为空才能继续。

   ```sh
   docker compose -p '<旧项目名>' stop factory-pool && \
   docker compose -p '<旧项目名>' ps --all && \
   docker ps -q --filter label=com.docker.compose.service=factory-pool
   ```

   Compose 配置了 `restart: unless-stopped`，旧宿主机恢复供电后可能自动拉起旧容器。旧机不可达时，必须通过带外管理或本地操作先停容器再恢复网络，或始终保持隔离。不要使用 `docker compose down -v`，它会删除数据卷。

2. 按部署章节准备目标 `.env` 和备份目录。将 `COMPOSE_PROJECT_NAME=factory-pool-restored` 写入目标 `.env`，项目名须为未使用过的新项目名，使后续终端也使用同一数据卷。若当前终端已设置 `COMPOSE_PROJECT_NAME`，先取消该环境变量以使用 `.env` 中的值。在目标仓库根目录执行以下命令，将两个源文件路径替换为选定的数据库备份及对应原始密钥。各步以 `&&` 连接，失败即停止。

   ```sh
   unset COMPOSE_PROJECT_NAME && \
   docker compose create --build && \
   container_id="$(docker compose ps --all --quiet factory-pool)" && \
   data_dir="$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}' "${container_id:?未找到服务容器}")" && \
   sudo install -m 0600 -o 65532 -g 65532 '<数据库备份文件>' "${data_dir:?未找到数据卷挂载}/pool.db" && \
   sudo install -m 0600 -o 65532 -g 65532 '<原始 master.key 文件>' "${data_dir:?未找到数据卷挂载}/master.key" && \
   docker compose up -d
   ```

3. 新卷会重新生成 `admin.token`，旧管理员令牌失效。若配置了 `FP_ADMIN_TOKEN`，则使用配置的令牌。使用自动生成的令牌时，在同一终端读取目标卷中的新令牌。

   ```sh
   sudo cat -- "${data_dir:?未找到数据卷挂载}/admin.token"
   ```

4. **从备份启动后会进入安全模式，续期暂停。** 确认旧实例已经停止或保持网络隔离，再在目标管理台点击「恢复续期」。账号状态最初沿用快照，失效账号可能仍显示「可用」，待恢复续期后到达续期时间才会陆续变成「需重新登录」。对这些账号重新登录 Droid，取得新的刷新令牌后批量重新导入。导入完成后退出 Droid 登录。

## 运维

`FP_REFRESH_RATE` 控制每秒续期请求数，默认 `5`。`FP_REFRESH_LEAD` 控制提前续期时间，默认 `30m`。在 `.env` 中调整后重新创建容器。容量规划须满足 **账号数 / 续期速率 < 提前量**，时间单位统一为秒，并为上游延迟、失败重试和并发限制留出余量。

- 500 个账号按默认 5 次/秒计算约需 100 秒，小于 30 分钟（1800 秒）。
- 10000 个账号按默认 5 次/秒计算约需 2000 秒，超过 1800 秒。按 10 次/秒计算约需 1000 秒，小于 1800 秒，实际速率须符合上游限制。

`stop_grace_period: 100s` 覆盖默认 `FP_SHUTDOWN_GRACE=30s` 的 HTTP 请求排空，以及之后在途续期最多 30 秒和最终落库最多 30 秒，并留出余量。脱离请求取消的在途导入也需要完成续期和落库。Compose 使用 `restart: unless-stopped`。

流式请求在默认 30 秒排空期限内仍未结束时，HTTP `Shutdown` 会超时，日志包含 `context deadline exceeded`，进程以状态码 1 退出。关闭时若日志报告 `async writes during close`，丢弃关闭期的异步写也可能导致非零退出。这些都是已知的关闭行为。

### 需重新登录的处理

账号显示「需重新登录」时，按原因处理。

- 原因是 `upstream 401` 或 `upstream 403` 时，表示上游在真实请求中拒绝了这个凭据，需要重新登录 Droid 并重新导入账号。手动「续期」不会恢复这类账号。
- 原因是「刷新令牌已失效」「续期结果不确定，令牌已失效，请重新登录」这类由续期器置位的原因时，可以通过手动「续期」恢复，修好上游配置后点一次即可。

`static_headers` 配错会导致上游返回 403，可能一次性把多个账号标成「需重新登录」。首次部署、`docs/upstream.md` 尚未提供、正在试参数的阶段，要特别注意核对固定请求头配置。

## 上游参数

`docs/upstream.md` 现在给出的是一组**未经核实的假设值**，来自社区项目 droid2api 的源码，已写入 node223 的实例以便拿到真实账号后直接试。**它不等于事实**：导入第一个真实账号并跑通一次端到端对话之前，不要认为服务可以投入使用。该文件里「必须核实的开放问题」一节列出了 8 项待定事项，其中前两项（`x-session-id`、`x-factory-org-id` 本服务都不发）可能需要改代码而不是改配置。

- `token_url` 是刷新令牌续期的地址。
- `client_id` 是续期请求所需的客户端标识，按上游要求填写。
- `token_format` 是续期请求格式，支持 `json` 或 `form`。
- `static_headers` 是转发消息请求时附加的固定请求头。
- `system_prefix` 是转发消息时插入系统提示词开头的内容。
- `messages_url` 是消息请求的上游地址。
- `models_url` 是导入账号时验证访问令牌的模型列表地址。
- `beta_allowlist` 是允许转发的 `anthropic-beta` 项目。
- 实际可用的 Claude 模型 ID 用于管理台的模型映射，将客户端别名映射到上游模型。

## 已知限制与后续工作

`docs/followups.md` 记录合并时明确延后的工作：真实账号验证（Task 15）需要核实的
6 项、设备码登录（Task 14）的前置条件、管理台浏览器走查清单、9 项跨模块缺陷、
4 项运维改进，以及性能目标的适用包络。首次部署前建议先读第 1 节和第 4 节。
