# rbittorrent

`rbittorrent` 是一个面向 Rust 与 BitTorrent 协议学习的下载器。项目按 BEP 逐步实现，优先保证协议字节、状态机和恢复语义正确，并通过本地 mock、真实 WebTorrent/`utp-native`、qBittorrent 及 Ubuntu 官方 tracker 验证互操作性。

当前版本为学习路线完成基线 `0.1.0`。

Linux 服务器的 API/DHT 常驻服务安装、升级和日志查看见 [systemd 部署说明](docs/deploy-systemd.md)。

## 已实现能力

- BitTorrent v1 torrent 文件与 magnet URI 下载。
- HTTP/HTTPS tracker、UDP tracker、multi-tracker tier 与 compact IPv4/IPv6 peer。
- TCP peer transport，以及 BEP 29 uTP 优先、TCP 回退。
- 进程级共享 TCP listener；所有 torrent 共用一个 UDP/uTP listener，并使用相同数字端口。
- BEP 5 DHT、IPv6 DHT 数据结构与显式 IPv6 seed。
- BEP 9 metadata exchange、BEP 10 extension protocol、BEP 11 PEX 与 BEP 14 LSD。
- 私有 torrent 的发现隔离。
- 多文件、选择文件、padding 文件、断点恢复与原子状态落盘。
- `TorrentTaskManager` 多 torrent 并发下载；当前命令行每次启动一个 torrent。
- 下载和上传 peer 会话、choke、request、cancel、keep-alive、piece SHA-1 校验。

学习路线包含以下 16 个协议：BEP 03、5、7、9、10、11、12、14、15、20、23、27、29、32、47、53。详细实现记录见 [学习路线](docs/learning-roadmap.md)。

## 构建

需要 Rust 2024 edition 对应的稳定工具链。

```bash
cargo build --release
```

生成的程序位于 `target/release/rbittorrent`。

## 使用

下载 torrent 文件：

```bash
rbittorrent ./example.torrent ./downloads
```

下载 magnet：

```bash
rbittorrent 'magnet:?xt=urn:btih:...' ./downloads
```

指定一个或多个 IPv6 DHT seed：

```bash
rbittorrent 'magnet:?xt=urn:btih:...' ./downloads \
  --dht-seed6 '0123456789abcdef0123456789abcdef01234567@[2001:db8::1]:6881'
```

IPv4 Mainline DHT bootstrap 默认启用。覆盖默认 bootstrap 列表：

```bash
rbittorrent 'magnet:?xt=urn:btih:...' ./downloads \
  --dht-bootstrap dht.example.org:6881 \
  --dht-bootstrap 192.0.2.10:6881
```

在离线测试或受限网络中禁用公网 bootstrap：

```bash
rbittorrent ./example.torrent ./downloads --no-dht-bootstrap
```

为 tracker 连接指定本机源地址：

```bash
rbittorrent ./example.torrent ./downloads \
  --tracker-source 192.0.2.10 \
  --tracker-source 2001:db8::10
```

从 HTTPS 文本地址获取公共 tracker 列表，并在本次运行中作为最低优先级 fallback tier：

```bash
rbittorrent ./example.torrent ./downloads \
  --public-tracker-list https://example.org/trackers_best.txt
```

列表下载失败不会阻止任务启动。程序不会改写 torrent 或 magnet；重复、非法和超限条目会被忽略，BEP 27 private torrent 不会接入公共 tracker。由于 magnet 在取得 metadata 前无法确认 private 标志，公共 tracker 不参与未知 metadata 的首次发现；无自带 tracker 的 magnet 仍需通过 DHT、缓存或显式 peer 取得 metadata。

公开 torrent 运行过程中 announce 成功的 tracker 会写入下载目录的 `.rbittorrent/trackers.json`，记录 URL、最近成功时间和网络健康状态。后续启动会优先加载这些已验证地址，再合并本次 `--public-tracker-list` 提供的静态候选；只有真正成功的候选才进入注册表。网络、DNS、超时或响应解析失败会按 1、5、15、60 分钟退避，成功后立即恢复；连续失败至少 5 次且超过 30 天没有成功的地址会被淘汰。tracker 明确返回 `failure reason` 只表示不服务当前 torrent，不降低全局网络健康；`stopped` 失败也不计入。private torrent 的 tracker 不会读取到当前任务，也不会写入全局注册表。

运行期间按 `Ctrl-C` 会触发优雅停止，发布最新统计并原子保存恢复状态。运行日志写入下载目录下的 `rbittorrent.log`；任务状态和 peer/metadata 缓存保存在下载目录及 `.rbittorrent` 子目录中。

## 测试

默认完整回归：

```bash
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

WebTorrent/`utp-native` 实战测试默认 ignored，需要仓库已有的本地 Node 依赖：

```bash
cargo test --test bep29_webtorrent_test \
  webtorrent_seeds_complete_file_to_rbittorrent_over_utp \
  -- --ignored --exact --nocapture
```

真实公网或局域网 peer 测试不会进入默认测试套件，避免 CI 依赖外部服务。

## 当前限制

- 只支持 BitTorrent v1；尚未实现 v2 或 hybrid torrent。
- 尚未实现 peer protocol encryption。
- 尚未实现 UPnP、NAT-PMP 或 PCP 自动端口映射。
- 公网 DHT bootstrap 当前只自动解析 IPv4 endpoint；IPv6 DHT 仍从显式 seed 或持久化路由节点启动。
- CLI 尚未提供常驻 daemon、任务列表或交互式多 torrent 管理界面。
- 这是学习项目，不以成熟客户端的带宽调度、磁盘缓存或长期做种性能为目标。

请只下载和分享你有权使用的内容。
