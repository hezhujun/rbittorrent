# 全局上传与下载限速

上传与下载各使用一个进程级额度桶，同一个 service 进程中的所有任务和 peer 共用对应方向的额度。CLI 下载器是独立进程，不与另一 CLI 或 service 合并额度。Web 的设置作用于当前所选后台，不能据此推断其他后台的额度。

`0` 表示不限速。API 和持久文件使用整数 **字节/秒**，范围为 `0..=1_073_741_824`；CLI 和 Web 显示 **KiB/s**，`1 KiB = 1024` 字节，上限为 `1_048_576 KiB/s`。上下行独立，设置其中一个方向不会要求另一个方向同时受限。

## CLI

```sh
rbittorrent ./example.torrent ./downloads \
  --upload-limit-kib 64 --download-limit-kib 1024
```

这表示该下载器进程上传 `65_536` 字节/秒、下载 `1_048_576` 字节/秒。两个参数都可省略，默认 `0`；`--upload-limit-kib 0` 或 `--download-limit-kib 0` 显式取消对应限制。参数接受非负十进制整数，拒绝小数、负数、重复参数、缺值以及转换或范围溢出。

CLI 在开始准备任务前初始化进程额度，不保存到 service 设置。`rbittorrent-service` 本次不提供同名覆盖参数，使用下面的持久 API 设置，避免启动参数与运行中更新产生优先级冲突。

## Service API 与 Web

`GET /api/v1/settings` 在原响应中增加以下两个字段：

```json
{
  "uploadLimitBytes": 65536,
  "downloadLimitBytes": 1048576
}
```

`PUT /api/v1/settings` 使用相同字段；请求仍须带原有的 `publicTrackers`、`maxWorkingTrackers`、`autoResumeInterrupted` 设置。应先读取设置，在保留这些现值的完整请求中修改额度，不能为了修改限速而把 Tracker 列表替换成空数组。认证与原 settings API 相同。

省略一个限速字段表示保留该方向的现值；两个都省略的旧客户端请求也不会把额度重置为零。`null`、字符串、负数、小数和超过上限的字节值会被拒绝。并发更新仍按服务原有设置事务顺序处理，缺省值在执行事务时合并，避免旧请求覆盖排在它前面已保存的新额度。

设置保存在下载根目录 `.rbittorrent/public-trackers.json`，持久字段为 `upload_limit_bytes` 和 `download_limit_bytes`。旧文件缺字段时默认 `0`；非法值明确报错。服务在恢复任务前加载额度，自动收集 Tracker 时保留它们。更新先完成原子保存和目录同步，再同步应用到运行中的额度桶；保存失败不更改当前活跃额度，并沿用原设置事务的磁盘恢复与错误报告规则。

Web 的 Settings 页面在现有表单内提供上传、下载额度，统一保存。Web 可输入能精确换算为整数个字节的小数 KiB/s，例如 `1.5` 为 `1536` 字节/秒；CLI 仍只接受整数 KiB/s。新 Web 连接未提供两个字段的旧后台时，禁用限速输入并提示升级，仍可保存原有设置。若发出了限速请求而后台响应没有限速字段，不能显示为限速保存成功。

**仅修改限速不会停止或重启下载**，等待额度的传输会观察动态更新。若同时改变需要重载的 Tracker 设置，仍执行原来的停止、checkpoint、保存与 Restart 流程，保留用户已手动停止的任务。

## 计量边界

限速针对应用层 torrent payload 调度，不是网卡或整机流量整形：

- 每个方向允许共享的 **16 KiB 突发**，之后按配置的字节/秒补充额度；该突发由整个进程共用，不是每个 peer 各自获得一份。
- Peer 下载在发出 block Request 前申请预计 payload 额度；上传在发送 Piece payload 前申请额度。重试、已发出的请求及已经获准的在途数据不能被新的低额度追溯撤销，短窗口实测流量可以高于配置值。对不遵守协议的远端主动推送，不承诺按入口字节强制整形。
- HTTP Seed 与 WebSeed 下载共用下载额度。响应 payload 按最多 16 KiB 单元交给组装器；reqwest、TCP/TLS 和操作系统可能已经接收并缓存更多数据。WebSeed 限速时缩小后续 range 请求，已发出的请求仍在原有边界内处理。不能把应用读取节奏当作网络接口的精确瞬时速率。
- 握手、Request/Cancel、keep-alive、元数据交换、Tracker/DHT 等控制流量不计入 payload 限额；传输协议、加密及网络重传开销也不计入该额度。
- 等待本地额度应保持可取消，不占用 torrent 共享状态锁，也不消耗远端请求本身的网络等待预算。已开始的帧读写、有效 payload 提交和 checkpoint 继续遵守原有超时及可靠收尾规则。

五个完整秒窗口的加权速度显示保持原算法，它既不是限速器的计时器，也不是每一瞬间的严格上限。限速值表示允许的调度额度，不保证实际下载能达到该速度，也不按任务平均分配。

## 本轮验收结果

2026-10-13，版本 0.3.0：

- 完整 `cargo test --locked --offline -- --test-threads=1`：2070 通过、0 失败、10 项按原条件忽略，包含真实 TCP/uTP/DHT 共享端口与进程集成测试。
- 新增 28 项 Rust 回归：额度共享/FIFO/动态调整/取消退款、低速与半帧超时、控制帧完整写入、未请求块、Seed 网络预算、CLI/API 持久化及旧客户端兼容；均纳入完整回归。
- `cargo clippy --locked --offline --all-targets -- -D warnings` 与 18 个改动 Rust 文件的 scoped rustfmt 检查通过。
- Web：324 项测试、生产服务回归 1 项、typecheck、lint 和生产构建通过；版本清单一致性检查通过。

首轮编译发现并修复 Seed 错误临时值跨 await 的 Send 问题与测试字段类型；首轮完整库测试暴露两项 I/O 错误类型丢失，改为在 select 后原样返回读取错误，最终完整回归确认恢复。交叉审查补上控制帧不可被额度唤醒打断与 legacy 未请求块拒绝的回归。macOS 大型调试测试程序链接器提示 unwind section 较大，测试正常完成；严格 Clippy 无警告。

原始验收日志保留在本机 `/tmp/rb-transfer-limits/`，不作为部署产物。本轮未推送、未部署；线上实例须按版本身份实际升级后才支持限速。公开库调用者若自行给 Seed 的 reqwest Client 配置整体请求超时，该额外约束仍生效；生产 Seed 客户端未设置该超时。
