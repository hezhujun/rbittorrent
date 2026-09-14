# 发现来源详情与实时速度验收

本步补齐已有 DHT、PeX、LSD、TEX 的任务级观测，在详情 Tracker 区域按上述顺序置于普通 Tracker 前。来源区分等待首次结果、查询中、成功、空结果、失败和禁用；不再用通用占位文本代替实际返回结果。候选观察次数允许重复，不代表独立 peer 或已连接数量；TEX 展示 Tracker 候选与验证数，不伪造 peer/seed/leech 数。private 与运行期不可用来源保持禁用。这里只补已有协议的可观测性，不新增此前缺失的网络能力。

速度由有效新 block 接收与成功上传 payload 写出驱动，使用 2 秒滚动窗口、250 毫秒有界桶；整片提交不会再次计速。完成度、累计持久化字节与 hash → payload sync → verified → checkpoint 顺序不变。页面每次请求完成后等待 1 秒刷新；只有展开的活跃详情继续轮询，关闭、终态、卸载后清理，失败保留最近结果并重试。有效 payload 速度不包含重复 block 和协议开销，也不是 CLI 日志速度的改造。

## 测试

先补来源状态/取消/旧 generation 隔离、半片真实 wire 传输和前端串行轮询测试，再完成实现。Rust 完整默认与集成测试 1573 passed、0 failed、8 ignored，共 30 套；其中 lib 1411 passed / 3 ignored。严格 Clippy、cargo fmt 检查通过。Web 17 文件、109 tests，通过 lint、typecheck 与生产 build。历史报告的数字不替代本次结果。

## Debian 隔离实战

官方 Ubuntu torrent `62a4d9e139f3315f8716bcccca0cc984a9809da1`，运行 90 秒，独立下载目录 `/home/user/rbittorrent-peerdiag.7bUkCs/detail-telemetry`。使用 13 个缓存候选启动；DHT 先返回空结果，随后返回 25 个候选，PeX 的候选观测持续更新。LSD/TEX 没有事件，正确显示等待首次结果，不能据此声称它们已通过公网端到端交换。

停止后 1020 片（255 MiB）独立 SHA-1 校验成功，冷恢复同样为 1020 片且 stopped；峰值 31 个 peer，停止耗时约 0.65 秒。相邻完整片数相同且速度非零的采样共 2 次，结合半片本地 fixture 证明速率不再依赖整片完成。前四来源顺序为 dht/pex/lsd/tex。实战样本受公网波动影响，不用作吞吐胜负结论。

## 部署

后端与三个 Web 运行文件已一起更新。安装及运行二进制 SHA-256：

`c82c54f2456d725e6f9141ebfbd3075fe69b72de1cc21034cd4c62bb98358958`

新备份：`/home/user/.local/opt/rbittorrent/backup-detail-telemetry-kao3506v`，包含此前二进制、被替换 Web 文件及恢复状态。安装审计：`/home/user/rbittorrent-peerdiag.7bUkCs/deployment-detail-telemetry.json`。

部署前两个现存任务完成片数为 cc50…2cd2：48，cd55…ac70：0。保留用户任务与手动停止记录，未重新添加用户移除的任务。API/Web 均 active，health=ok，Web HTTP 200；新增 Web 轮询模块本地/安装文件 SHA-256 一致。原 qBittorrent 实例未改动。

部署后日志仍有 peer connection refused/reset/timeout/early EOF；没有 panic。本次可观测性与速度显示验收通过，不能将服务健康或 Ubuntu 下载成功解释为现有两个稀疏 swarm 已持续供数。远端 reset 的具体原因仍需端点或抓包证据，不能靠错误字符串下结论。
