# Linux systemd 部署

从 `0.2.0` 起，部署使用固定 `vMAJOR.MINOR.PATCH` 标签导出的源码包，记录归档/产物 SHA-256；部署后分别核对 API `/api/v1/version` 和 Web `/version.json` 的版本、commit 与 `dirty: false`。版本打包、比较及旧部署迁移见[版本管理](versioning.md)。

`tools/deploy-service.sh` 安装 Rust API 和 DHT 发现服务。前端 `web/` 不包含在此脚本中。

启动配置默认设置 `RUST_LOG=rbittorrent=debug,rbittorrent_service=debug`，应用 DEBUG 日志写入 journal。Debian 既有 user service 使用持久的 `~/.config/systemd/user/rbittorrent.service.d/20-debug.conf` 加载 `~/.config/rbittorrent/debug.env`，避免重启机器后丢失 `/run/user` 下的临时日志配置。

## 安装

在目标 Linux 服务器上准备 Rust 工具链、项目编译依赖和 `curl`，使用普通用户编译，再以 root 权限安装。服务器必须正在运行 systemd，并提供 `systemd-analyze`、`useradd` 和 `groupadd`。

```bash
cargo build --release --locked --bin rbittorrent-service
bash tools/deploy-service.sh --dry-run
sudo bash tools/deploy-service.sh
```

脚本创建不可登录的 `rbittorrent` 系统账号，原子替换程序文件，校验并安装 unit，设置开机启动，重启服务并检查 HTTP 健康接口。必须使用与服务器架构兼容的 Linux 二进制，不能复制 macOS 构建产物。

| 项目 | 默认值 |
|---|---|
| 程序 | `/opt/rbittorrent/rbittorrent-service` |
| Unit | `/etc/systemd/system/rbittorrent.service` |
| 下载与持久化数据 | `/var/lib/rbittorrent` |
| HTTP API | `127.0.0.1:3000`，仅本机 |
| DHT | `0.0.0.0:6881`，UDP |
| 发现数据库 | `/var/lib/rbittorrent/.rbittorrent/discovery.sqlite` |

按服务器防火墙和云安全组配置放行 **UDP 6881**；如果服务器位于 NAT 后，还需要相应 UDP 端口映射。脚本不修改防火墙。HTTP 尚无认证，保持 loopback 监听；远程访问可使用 SSH 隧道：

```bash
ssh -N -L 3000:127.0.0.1:3000 user@server
```

本地 API 地址为 `http://127.0.0.1:3000/api/v1/health`。此地址提供后端接口，不是 Web 页面。

## 自定义配置

### 在 Mac 上交叉编译，VPS 仅运行

对于 x86_64 Ubuntu 20.04（glibc 2.31），可以使用 [cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild) 在本机构建。目标架构和 glibc 版本应先通过服务器的 `uname -m` 和 `getconf GNU_LIBC_VERSION` 确认。

```bash
python3 -m venv /tmp/rbittorrent-cross-env
/tmp/rbittorrent-cross-env/bin/pip install ziglang==0.13.0 cargo-zigbuild==0.23.4
rustup target add x86_64-unknown-linux-gnu
PATH="/tmp/rbittorrent-cross-env/bin:$PATH" cargo zigbuild \
  --release --locked --target x86_64-unknown-linux-gnu.2.31 \
  --bin rbittorrent-service
```

产物位于 `target/x86_64-unknown-linux-gnu/release/rbittorrent-service`。把二进制与 `tools/deploy-service.sh` 上传到服务器后，用 `sudo bash deploy-service.sh --binary /上传目录/rbittorrent-service` 安装。服务器不需要 Rust 工具链；升级也在本机构建后上传。

### 安装参数

```bash
sudo bash tools/deploy-service.sh \
  --binary ./target/release/rbittorrent-service \
  --data-dir /srv/torrents \
  --http-port 3000 \
  --dht-port 16881
```

端口接受 1024–65535。数据目录必须为规范化绝对路径，只使用英文字母、数字、`/`、`.`、`_`、`-`，不能包含空格、重复斜线、末尾斜线或 `.`/`..` 路径段；不能位于临时目录或脚本保护的系统目录中。已有目录必须属于 `rbittorrent`，脚本不会递归更改已有文件的所有者。迁移已有数据时，应先停止原服务，再检查全部数据文件的所有者和读写权限。

`--dry-run` 只输出 unit，不要求 Linux、root 或已构建程序，不写文件。`--no-start` 安装程序和 unit、执行 daemon-reload，但不启用或重启服务；已有进程继续运行旧程序，之后可手动执行 `sudo systemctl restart rbittorrent`。

## 运维与升级

```bash
sudo systemctl status rbittorrent --no-pager
sudo journalctl -u rbittorrent -f
sudo systemctl stop rbittorrent
sudo systemctl start rbittorrent
```

unit 使用 `SIGINT` 触发当前服务的 Ctrl-C 清理路径，给任务 checkpoint、Tracker 清理和 DHT 关闭最多 90 秒。服务以普通账号运行，默认新文件权限受 `UMask=0077` 限制，系统目录只读，数据目录可写。

升级时重新构建并执行同一安装命令，保留原来的 `--data-dir` 和端口参数。脚本不会删除下载内容、任务恢复状态或发现数据库；它也不自动迁移数据或回滚失败的升级。健康检查失败时查看 journal，修复后重新运行。备份数据库与恢复文件前先停止服务，再备份整个数据目录。

运行时添加 DHT 节点可通过 Web 的 Add DHT node 或 `POST /api/v1/discovery/nodes`，详见 [DHT 发现说明](dht-discovery.md)。运行时节点不会写成持久化 bootstrap 配置。

## 离线验证

```bash
python3 tools/test_deploy_service.py
```

测试检查 Bash 语法、默认与自定义 unit、端口边界、路径和配置注入拒绝。实际安装还会执行 `systemd-analyze verify` 和服务健康检查；离线测试不替代 Linux 上的真实启停验证。
