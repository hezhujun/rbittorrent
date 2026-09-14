# 从公网服务器完整同步采集数据库到 Debian

在本机项目目录运行，使用现有 SSH 配置，不保存密码。不需要 Debian 能 SSH 回源服务器。本工具只替换 `discovery.sqlite`；源库中的全部记录、别名、采集设置与配额暂停状态一起覆盖目标库，Debian 独有记录会消失。下载文件、任务恢复 JSON、`.checkpoint-meta`、认证与 service 配置不在同步范围。

## 常用命令

```bash
# 默认仅预演：只读检查两端数据库结构、完整性、记录数量
python3 tools/sync-discovery.py

# 同时保存当前目录 discovery.sqlite 并完整覆盖 Debian：已有文件先备份
python3 tools/sync-discovery.py --apply

# 直接从 Debian 经局域网保存到当前目录（推荐用于获取 Debian 当前数据）
python3 tools/sync-discovery.py --from-debian --apply

# 从公网源只同步到当前目录，不连接 Debian
python3 tools/sync-discovery.py --local-only --apply
```

默认源 SSH 为 `203.0.113.10`（本机配置解析为 ubuntu），源库为 `/var/lib/rbittorrent/.rbittorrent/discovery.sqlite`。读取使用 `sudo -n python3`；源端需要已有免密码 sudo 许可。目标 SSH 为 `user@192.0.2.214`，目标库为 `/data/repository/user/Videos/_videos/rbittorrent/.rbittorrent/discovery.sqlite`。两端需要 Python 3.9+（含 sqlite3）、SSH；目标使用既有 user-systemd 的 `rbittorrent.service` 和 `rbittorrent-web.service`，健康检查沿用 API 3000、Web 5173。

可用 `--source-host`、`--source-db`、`--target-host`、`--target-db` 覆盖路径或 SSH 别名；源 SSH 用户能直接读取数据库时添加 `--no-source-sudo`。不要将密码写进参数，继续使用 SSH key/config。此脚本针对上述直接部署方式，不适用于未经调整的 Docker/system-level systemd 部署。

## 每次正式执行

1. 两端只读 `quick_check` 和当前采集目录 schema 检查，不兼容则退出。
2. 源端 SQLite online backup 生成 owner-only 一致快照，包含已提交 WAL；源服务不停止。通过本机临时文件中转，SHA-256 校验目标上传文件；不直接 scp 正在写入的数据库。
3. 目标取得排他同步锁，准备同目录候选文件。停止 Web/API，备份目标旧库到 `.rbittorrent/discovery-backup-<随机后缀>/discovery.sqlite`。旧库备份成功且持久化后才替换。
4. 原子替换整个数据库，恢复原来 active 的 API/Web 并检查健康；原本停止的服务保持停止。源库里的 fetching 由服务既有启动恢复规则转回 pending。
5. 启动/健康检查失败会尝试停止新服务、原子恢复旧库，再恢复此前活跃的服务。回滚本身失败时脚本报错，需检查服务；断电、SIGKILL、网络断开等不能承诺自动收尾。

目标备份目录权限 0700，数据库 0600，报告 `sync-report.json` 记录旧库统计、快照 SHA 与恢复的 unit。脚本正常退出会删除源、本机和目标上传临时文件；强杀可能留下 `.discovery-sync-upload-*`，确认没有同步进程后才能清理。备份不自动删除，避免频繁同步覆盖唯一回滚点；应定期按自己的保留策略清理旧备份。

完整同步每次传输约一个数据库大小。本次预演源约 206 MiB，目标约 35 MiB，运行期间会同时需要快照、上传候选和旧库备份的空间。停止窗口包括旧库备份、原子替换和服务启动；已有下载连接会短暂中断。

需要手动恢复某次备份时，可把该备份作为源，仍使用同一工具的预演、备份与完整替换流程：

```bash
python3 tools/sync-discovery.py \
  --source-host user@192.0.2.214 --no-source-sudo \
  --source-db /完整路径/discovery-backup-xxxx/discovery.sqlite
# 核对后在相同命令末尾添加 --apply
```

## 本次验证

9 项离线测试通过：WAL 快照、禁止覆盖快照、symlink/缺失文件、全量替换及设置覆盖、旧库备份、启动失败回滚、schema 拒绝、二进制快照传输、错误校验和清理与并发安装互斥（部分情形在同一测试覆盖）。运行：

```bash
python3 -m unittest discover -s tools -p test_sync_discovery.py
```

2026-09-14 已通过两端真实只读预演：源 ready=2477、pending=305797、retry_wait=77286、fetching=3；目标 ready=545、pending=719、retry_wait=9550。这些是当时快照，采集会持续变化。本次按要求只生成脚本并预演，**没有执行生产覆盖或重启**。真实完整替换尚未执行，服务控制与失败回滚用离线 mock 验证。

## 当前目录副本

默认把同一份源快照保存在运行命令时的 `./discovery.sqlite`，可用 `--local-output /绝对路径/副本.sqlite` 指定。已有本地副本会先生成 `discovery-backup-*/discovery.sqlite` 备份，再原子替换；副本与锁/备份已加入项目 Git 忽略规则。此输出是独立快照，禁止指向服务的 `.rbittorrent` 运行数据库，也拒绝现存 WAL/journal sidecar；不要在本地副本被其他程序写入时同步。

默认预演仍不写本地副本。正式 apply 先完成本地副本，再覆盖 Debian；若 Debian 阶段失败，本地新副本保留，两端不是跨主机原子事务。只需要本地时使用 `--local-only --apply`。本步增加本地替换、备份和运行路径拒绝回归，合计 11 项离线测试通过。

`--from-debian` 会把目标 Debian 当作只读源并隐含 `--local-only`，无需 sudo、不停止服务、不覆盖 Debian；不带 `--apply` 仍只预演。它取得 Debian 当前数据，不代表公网服务器已经同步到 Debian。

本地实际同步已完成：从 Debian 取得 37,097,472 字节一致快照，ready=545、pending=719、retry_wait=9550；SHA-256 `d877f53db12695fc24ecbf6f5c3928f4460a19fee241d690ccaed25fea37b6e9`。本地文件与传输快照一致，Debian 未重启或替换。包含 Debian 快捷预演路由的离线回归合计 12 项通过。

源库持续写入时，分批 backup 可能因新提交重新开始；脚本现固定读取事务的视图，复制完成即释放源锁，再校验快照。WAL 源允许写入继续，DELETE journal 源在复制期间可能短暂等待写锁；不停止源服务。新增并发写入回归先失败后通过，当前共 13 项离线测试。

### 在 Debian 上直接拉取公网源

公网中转慢时可把脚本放在 Debian 上执行（该机器须已具备连接源端的 SSH 身份）：

```bash
python3 /home/user/rbittorrent-peerdiag.7bUkCs/sync-discovery.py \
  --target-local --source-host ubuntu@203.0.113.10 \
  --local-output /home/user/rbittorrent-peerdiag.7bUkCs/public-discovery.sqlite --apply
```

`--target-local` 使目标操作直接在当前 Debian 进程执行，不 SSH 回自身；仍检查、备份和控制原 user-systemd 服务。完成后在本机运行 `--from-debian --apply` 取得已更新的库。SSH 开启压缩和 `IPQoS=none`，减少重复文本/索引的传输量。当前 14 项回归通过。

### 低速公网链路传输

当前脚本先在源端固定 SQLite 读取快照，再压缩为 XZ；最多 8 个 SSH 通道各读取同一压缩文件的不重叠区间。重组、解压后必须匹配源端快照字节数及 SHA-256 才能发布；快照生成完成后源库的新写入不会混入分段。临时压缩包正常退出时清理，备份继续保留。相关固定读视图、分段重组、源校验及本机目标路由等回归共 15 项通过。

## 2026-09-15 公网完整覆盖已实际完成

先前“未覆盖”的记录是历史预演状态。本次由 Debian 直接拉取公网固定快照，原始 217,198,592 字节，XZ 138,700,104 字节；8 路传输重组后 SHA-256 为 `233c48c19dd634a6ee79a947f8904f81c771a844ffa9b7a399942b7fc7039a6d`，与源快照和安装前候选一致。

Debian 旧库备份：`/data/repository/user/Videos/_videos/rbittorrent/.rbittorrent/discovery-backup-iqz368i0/discovery.sqlite`，相邻 `sync-report.json` 保存安装审计。旧 ready=545；同步后 ready=2484、pending=309062、retry_wait=77790，quick_check=ok；源快照中的 fetching 经服务正常启动转回 pending。API/Web active、health=ok、Web HTTP 200。仅覆盖采集 SQLite，下载文件和任务恢复状态没有作为同步内容覆盖。

Debian 另保留原始已校验公网快照 `/home/user/rbittorrent-peerdiag.7bUkCs/public-discovery.sqlite`，可经局域网复制同一快照，不必再次从公网下载。

当前项目目录 `discovery.sqlite` 也已替换为同一公网快照，字节数与上述源 SHA-256 完全一致；本地旧库备份 `discovery-backup-p1zalkmo/discovery.sqlite`。本地固定快照保留 3 条 fetching；Debian 启动后将其转为 pending，ready 和总记录数一致。
