# 297731 元数据候选诊断

目标 `2977312862496cd7e596e431f6b71de92ef0b150`。

2026-09-17 23:54:42—23:56:44 HKT，qB 已取得元数据，7/4620 完整分片；累计下载增加 52220 字节，完整分片未增加。观察到供数端点 203.0.113.28:28014，qBittorrent/4.6.3，uTP，远端进度约 99.96%。rb 没有此 hash 的正式 files.json 记录，pending-tasks.json 显示 waiting_for_retry。不得将缺失的正式记录解释为总片数为零。

9 月 18 日继续检查：rb 第 5 次尝试仍因 203.0.113.20:6881/6882、203.0.113.34:50000、203.0.113.26:15000 连接超时退出。检查的近两小时 rb 日志没有 203.0.113.28；日志缺失本身不能证明从未尝试。

## 隔离端点验证

从 Debian 直接 TCP 连接 203.0.113.28:28014，BEP 3 握手匹配目标 hash。进一步 BEP 10/9 请求取得 92670 字节 raw info，SHA-1 匹配目标 hash，private=0，耗时 3.64 秒。未保存到正式缓存，未改变任何任务或 payload。

第一次元数据探针错误使用 21 字节 peer ID，远端关闭；修正为 20 字节后成功。不得将该次关闭归因于远端异常。TCP 成功不能证明 rb 生产 connector 或 uTP 路径必然成功。

## 代码路径与结论

`MagnetLink::announce_trackers` 调用 `request_magnet_bootstrap_tiers`；内部首个响应只要有 `tracker_peer_is_usable` 地址就返回，并取消尚未完成的查询。这是地址合法性检查，不是实际连接或元数据有效性证明。

`bootstrap_magnet_with_dht_and_connector` 合并该响应、缓存与显式候选，再一次性调用 metadata candidates downloader；全部失败通过 `?` 退出，没有在这次 bootstrap 内继续其余 Tracker。因此快返回死端点的 Tracker 可以反复成为赢家，使其他候选被遗漏。现场固定失败集合与此路径一致，但尚未通过生产路径注入有效端点验证全部因素。

修复方向：保留快速首批候选，但失败后在有界预算内推进尚未尝试的 Tracker，并排除本轮已失败 endpoint；成功元数据才结束发现。继续保留并发、候选数量和 Started/Stopped 生命周期边界。未知 private 时不能为了回退直接启用 DHT。本次仅诊断，不修改 Rust 或部署。
