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

1. 用管理员令牌登录管理台。首次导入前，在「上游配置」中设置 Factory 续期参数。`token_url` 默认为空，必须配置续期地址，否则导入会显示「续期验证失败」。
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

**从数据卷取出 `master.key` 并与数据库备份分开保存。** 它是 32 字节的二进制文件，需按文件复制，不能当文本复制粘贴。恢复账号凭据时需要备份对应的原始密钥。备份失败时只记录 `database backup or retention failed` 日志，首次启动 15 分钟后应确认备份目录里已有快照文件。

1. 在旧宿主机的原项目目录，用原 Compose 项目名停止旧实例，保留原数据卷。将 `<旧项目名>` 替换为实际值。

   ```sh
   docker compose -p '<旧项目名>' stop factory-pool
   ```

   Compose 配置了 `restart: unless-stopped`，旧宿主机恢复供电后可能自动拉起旧容器。旧宿主机不可达时，必须保证它重新联网前先在旧项目执行上述 `docker compose stop`，或者保持网络隔离，防止新旧实例同时续期、互相作废令牌。不要使用 `docker compose down -v`，它会删除数据卷。

2. 按部署章节准备目标 `.env` 和备份目录，在目标仓库根目录执行以下命令。将 `factory-pool-restored` 改为未使用过的新项目名，将两个源文件路径替换为选定的数据库备份及对应原始密钥。先导出项目名，恢复全程在同一终端使用它，让创建容器、定位卷和启动都指向全新的 `fp-data` 卷，保留旧卷用于回滚。

   ```sh
   export COMPOSE_PROJECT_NAME='factory-pool-restored'
   docker compose create --build
   container_id="$(docker compose ps --all --quiet factory-pool)"
   data_dir="$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/data"}}{{.Source}}{{end}}{{end}}' "${container_id:?未找到服务容器}")"
   sudo install -m 0600 -o 65532 -g 65532 '<数据库备份文件>' "${data_dir:?未找到数据卷挂载}/pool.db"
   sudo install -m 0600 -o 65532 -g 65532 '<原始 master.key 文件>' "${data_dir:?未找到数据卷挂载}/master.key"
   docker compose up -d
   ```

3. 新卷会重新生成 `admin.token`，旧管理员令牌失效。若配置了 `FP_ADMIN_TOKEN`，则使用配置的令牌。使用自动生成的令牌时，在同一终端读取目标卷中的新令牌。

   ```sh
   sudo cat -- "${data_dir:?未找到数据卷挂载}/admin.token"
   ```

4. **从备份启动后会进入安全模式，续期暂停。** 确认旧实例已经停止或保持网络隔离，再在目标管理台点击「恢复续期」。账号状态最初沿用快照，失效账号可能仍显示「可用」，待恢复续期后到达续期时间才会陆续变成「需重新登录」。对这些账号重新登录 Droid，取得新的刷新令牌后批量重新导入。导入完成后退出 Droid 登录。

## 运维

`stop_grace_period: 100s` 覆盖默认 `FP_SHUTDOWN_GRACE=30s` 的 HTTP 请求排空，以及之后在途续期最多 30 秒和最终落库最多 30 秒，并留出余量。脱离请求取消的在途导入也需要完成续期和落库。Compose 使用 `restart: unless-stopped`。

流式请求在默认 30 秒排空期限内仍未结束时，HTTP `Shutdown` 会超时，日志包含 `context deadline exceeded`，进程以状态码 1 退出。关闭时若日志报告 `async writes during close`，丢弃关闭期的异步写也可能导致非零退出。这些都是已知的关闭行为。

## 上游参数

「上游配置」的字段和参数说明见 [docs/upstream.md](docs/upstream.md)。
