# 本地下载数据通路性能基线

使用 release 构建、真实 loopback TCP seed 与生产 torrent runner，测量 v1、hybrid、纯 v2 的单任务/多任务下载。生产协议、调度、写盘和 checkpoint 策略不因测量改变。仅测试本地合成 private torrent，不访问公网 peer 或 Tracker。

## 运行

在仓库根目录执行：

```sh
cargo build --release --locked --offline --example download_baseline
python3 tools/download-baseline/test_run.py
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-download-smoke \
  --mib 1 --tasks 1,4 --piece-kib 256 --warmups 0 --repetitions 1
python3 tools/download-baseline/run.py \
  --binary target/release/examples/download_baseline \
  --output /tmp/rb-download-baseline \
  --mib 32 --tasks 1,4 --piece-kib 256,1024 --warmups 1 --repetitions 3
```

输出目录必须不存在，避免覆盖前次结果。指定 `--kinds v1,hybrid,v2` 可筛选版本；每次子进程最多运行 120 秒，可用 `--timeout` 调整。取消运行会回收本工具创建的 fixture 进程组。强制终止可能留下临时目录，正常执行则由 fixture 回收 payload；保留结果目录便于排查。

默认正式矩阵为 12 个组合，各预热一次、测量三次，运行顺序按轮次轮换。只生成当前组合的 payload，不将所有下载保留在磁盘。请保证 scratch 与输出目录有充足空间，并保持机器其它负载可比。

## 结果文件

- `metadata.json`：机器/解释器、工具链、源码基点、binary/harness/runner SHA-256、线程覆盖与命令参数。
- `production.diff`：相对源码基点的生产代码差异（本次必要的 hybrid 解析及停止竞态修复），对应哈希也写入 metadata。
- `results.jsonl`：每次完整原始测量，包括预热标志。
- `summary.json`：排除预热后的每组合中位数、最小值和最大值。三次测量不报告看似精确的 p95。
- 每组合子目录的 `stdout.jsonl` 与 `stderr.log`：fixture 原始结果与生产日志。任一验证失败退出非零并写 `failure.txt`，不生成完整成功汇总。

## 测量口径

`verified_mib_per_second` 使用独立验证通过的 payload bytes 除以生产下载和 runner 收尾耗时。生成 torrent、准备、最终独立读取校验不进入这一时间；等待 checkpoint 完成及 runner 退出纳入其中。完成观察每 5 ms 读取 checkpoint，存在轮询误差与额外文件读取开销；`persisted_complete_observed_seconds` 是观测上界。三版本都在结束后重新读完成位并逐字节比较 payload；v2 还调用生产 prepare 恢复重验，v1/hybrid 不将其描述为完整冷启动恢复。`shutdown_ms` 单列完成后取消至全部 runner 返回的耗时，不含随后 seed/Tracker finish；这是已完成下载的收尾，不代表任意下载中途 Stop 延迟。

CPU 的 user/system 时间和峰值 RSS 由 `os.wait4` 获取，Darwin 的 RSS 单位为 bytes，Linux 为 KiB。**它们覆盖整个 fixture 进程，包括 seed、fixture 数据生成、校验与清理**，不能解读为下载器独占资源。`cpu_average_cores` 是 CPU 秒 / 整个 fixture 墙钟秒，多核时可超过 1；外层进程退出检测间隔为 20 ms。

现有 `peer session summary` 提供诊断累计量：

- `accepted_bytes`：请求内新接收 block 的字节，并非所有 TCP 字节。
- `committed_bytes`：共享状态发布成功的片字节，早于 checkpoint ACK。必须与本次独立校验的总有效 bytes 一致。
- `payload_wait_us`：piece commit lane 等待，不是全部共享锁等待。
- `payload_io_us`：成功 payload persist 的等待，含 hash/write/sync，不是纯磁盘服务时间。
- `checkpoint_wait_us`：成功 checkpoint 调用的累计等待，含排队。

时间跨会话相加时会重叠，不能除以墙钟当成“磁盘忙碌百分比”；逐片 DEBUG 日志与会话摘要重复，不作二次相加。运行器固定 `RUST_LOG=info`，不继承外部 DEBUG/TRACE 等级。缺少摘要、缺失失败标志、失败会话、无效 timing 或未完成下载均拒绝计入干净样本。

每次使用新目录不等于冷缓存：本工具不清空 OS page cache，不控制 APFS/SSD 缓存、温度与系统负载。TCP 本地环回、一个 seed/任务和 private torrent 只用于可重复定位数据通路，不能推导公网 peer 发现、uTP、上传、多 peer 竞争或真实 swarm 速度。本报告不构成优化前后的提速结论；后续修改应使用同一矩阵比较。

fixture 的 v1/hybrid 准备流程沿用 loopback LSD/uTP socket，但 private torrent 不注册 LSD route，实际 connector 为 TCP-only；三版本都没有 DHT runtime。Tracker source IP 明确指定 loopback，使本地 Tracker 请求不受宿主代理环境重定向。整个 fixture 结束前等待 runner、seed 与 Tracker 收尾。

每个任务使用独立 TrackerManager 和独立下载目录/manifest；该模型覆盖进程级 checkpoint 写锁竞争，但不覆盖服务中多个 torrent 共用大 manifest 的增长开销。
