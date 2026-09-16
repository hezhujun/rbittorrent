# 实时速度数字平滑

用户反馈下载/上传速度数字跳动大、频繁归零。当前代码中每个有效新 block 及成功上传都会立即进入采样，不必等整片提交；主要显示问题是 2 秒矩形窗口将过期数据整批丢弃。间歇性供数时，同一批数据的贡献会从固定速度直接掉到零。

按用户确认改为 5 个完整的一秒窗口，从旧到新权重 1、2、3、4、5。显示速度为 `(B_oldest + 2*B_2 + 3*B_3 + 4*B_4 + 5*B_newest) / 15`，每个 B 为该秒传输字节数，结果单位 bytes/s。启动或无流量秒补零，始终除以 15；首秒保持初始值。当前未完成秒只累计，下一秒结算，避免部分秒的锯齿波动。

按采样器启动时钟划分固定秒，保留最多 5 个完成桶及 1 个当前桶。重复读取不改变窗口边界，不重复计数；跳过多个空闲秒也按真实时间淘汰。

这一调整平滑显示，不提高真实下载速度。代价是活跃任务短暂停顿后的速度逐渐回落，最后一个新 payload 后最多 6 秒归零；已停止、完成或失败的任务快照立即归零，累计下载/上传量不变。下载调度、snub、verified、checkpoint、进程流量计数均未更改。

Web 仍在每轮请求完成后间隔 1 秒刷新；原先 `Live · 2s` 文案纠正为 `Live · 1s`，提示说明 5 个一秒加权窗口。保留工作区现有 `web/vite.config.ts` 代理改动。

## 验证

- 新增突发数据渐变测试在旧实现失败，证明旧速度贡献没有逐渐衰减。
- 覆盖下载/上传渐变、空闲归零、连续流量量级、缓存有界、重复读取/整片提交不重复计数、终态不残留速度。
- 最终完整 Rust 回归 1616 passed / 9 ignored，严格 Clippy、cargo fmt --check 通过；Web 112 tests、typecheck、lint、build 通过。
- 新权重断言在旧线性实现先失败后通过；覆盖 1/2/3/4/5 精确权重、当前秒隔离、稳态精确速率、5 个完成桶加当前桶的上限、跳过空闲时间与整片提交不重复计速。真实会话测试改为等待 1.1 秒结算后检查未完成 piece 已产生速度。
- 首次全量暴露旧测试的 600ms 观察时点冲突，更新后通过；另一项 uTP 零窗口恢复测试首次超时，最终完整回归通过，未为此修改 uTP。
- 本次尚未提交或部署。上游源码对照见下文；未进行两客户端真实吞吐对比。

## 上游源码对照

- qBittorrent master 的 `TorrentImpl::downloadPayloadRate/uploadPayloadRate` 读取 libtorrent payload rate，停止时返回 0。libtorrent RC_2_0 `stat_channel::second_tick` 使用 `old * 4 / 5 + sample / 5` 指数平滑，sample 按实际 tick 毫秒换算。来源：https://github.com/arvidn/libtorrent/blob/RC_2_0/src/stat.cpp 。
- rqbit commit `002a34848162358e79c094f7284c5bcb210a54fa` 的 SpeedEstimator 保存 5 个历史快照，按累计字节差/实际时间差计算。Session 每秒采样，稳态约 5 秒；任务 live updater 每 100 毫秒采样，稳态约 0.5 秒。不能仅凭参数名 window_seconds 将任务窗口解释为 5 秒。来源：https://github.com/ikatson/rqbit/blob/002a34848162358e79c094f7284c5bcb210a54fa/crates/librqbit_core/src/speed_estimator.rs 及同版本 torrent_state/live/mod.rs、session_stats/mod.rs。
- 当前 rb 的 5 个一秒加权窗口实现与这两者均不相同：它保留确定的归零期限；qB 的指数平滑衰减更长。以上源码不能证明相同公网供数时哪一工具实际吞吐更高。
