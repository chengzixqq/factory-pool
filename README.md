# Factory 账号池

在内网集中管理 Factory 账号、续期令牌和分配成员密钥，供团队通过 Claude Code 使用。

## 部署与启动

在 Linux Docker 宿主机上使用 Docker Compose v2，从仓库根目录执行。首次部署时创建 `.env`，已有 `.env` 时直接编辑。

```sh
install -m 0600 .env.example .env
```

容器内监听 `0.0.0.0:8080`，HTTP 服务未设置 `ReadHeaderTimeout` 和 `IdleTimeout`。必须通过 Compose 端口绑定限制访问范围。`FP_BIND` 默认是 `127.0.0.1`，仅宿主机可访问。团队需从其他机器访问时，将它改为宿主机的内网 IPv4 地址，并通过防火墙限制来源。不要直接暴露到公网。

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

1. 用管理员令牌登录管理台。首次导入前，在「上游配置」中设置 Factory 续期参数。
2. 在「账号」→「导入账号」中粘贴 Droid 登录后的刷新令牌，每行一条。也可以粘贴由含 `refresh_token` 字段的对象组成的 JSON 数组，单次最多 500 条。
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

Compose 将 `FP_BACKUP_DIR` 设为 `/backup`。服务默认每 15 分钟生成一个 SQLite 快照，保留最近 96 份，文件写到宿主机的 `FP_BACKUP_HOST_DIR`（默认 `./backup`）。**从数据卷取出 `master.key` 并与数据库备份分开保存。** 恢复账号凭据时需要备份对应的原始密钥。

1. 停止旧实例，保留原数据卷。按部署章节准备目标 `.env` 和备份目录，并为目标环境使用全新的 `fp-data` 卷。若在同一宿主机恢复，可用新的 Compose 项目名创建独立的数据卷，恢复全程使用同一目标项目名。
2. 在目标项目执行 `docker compose create --build`，先创建容器和卷。用「读取管理员令牌」中的前两条命令定位目标卷的宿主机目录。
3. 从宿主机将选定的备份写入目标卷的 `pool.db`（容器内 `/data/pool.db`），并将对应的原始密钥写入 `master.key`。两个文件都设为 UID/GID `65532:65532`、权限 `0600`。完成后执行 `docker compose up -d` 启动目标实例。
4. **从备份启动后会进入安全模式，续期暂停。** 确认旧实例已经停止，再在目标管理台点击「恢复续期」。对令牌已失效的账号重新登录 Droid，取得新的刷新令牌后批量重新导入。导入完成后退出 Droid 登录。

## 运维

`stop_grace_period: 40s` 大于应用默认的 `FP_SHUTDOWN_GRACE=30s`，为 HTTP 请求排空后的续期落库留出时间。Compose 使用 `restart: unless-stopped`。关闭时若日志报告 `async writes during close`，丢弃关闭期的异步写可能导致偶发非零退出，这是已知行为，该报错本身不代表数据库损坏。

## 上游参数

「上游配置」的字段和参数说明见 [docs/upstream.md](docs/upstream.md)。
