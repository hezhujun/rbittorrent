# 元数据阶段公共发现与 DHT 缓存续查

目标 `213bb2d74ba2ccd0424eb2a35436a1548c49176a` 的原 magnet 没有 Tracker/显式 peer，两个缓存地址均标记为 DHT 来源。旧代码只判断“缓存是否非空”，把它们当成非 DHT 来源，使后续重试停止 DHT 查询，反复连接失效地址。全局公共 Tracker 则仅在 prepare 成功后加入，无法帮助取得第一份元数据。

## 新行为

- v1/hybrid 元数据 prepare 与 bootstrap 共用来源判断：没有显式 Tracker、没有 x.pe，且所有合法缓存候选都来自 DHT 时，允许继续公共发现。无缓存同样允许；无效地址不影响判断。显式/Tracker/来源不明的历史成功缓存仍保守隔离。
- 每次重试仍使用原磁力链接，读取当前 Manager 公共 Tracker 配置。符合上述条件且没有 metadata 时，将公共 Tracker 传给现有磁盘 metadata sweep；不改写用户 magnet、不把自动来源冒充显式来源。DHT 来源判断在加入公共 Tracker 前完成，因此两者可以在同一次 prepare 中使用。
- 旧缓存候选仍保留，新 DHT 候选与之去重合并；公共 Tracker 及返回 peer 继续按现有 SQLite 跨轮遍历规则，不因单轮预算耗尽丢弃后部候选。本步仍先完成已有 DHT lookup，再运行 metadata sweep，不宣称两个网络流程完全并行。
- 如果公共发现取得的 hash 校验正确元数据包含 private 标志，保存元数据以记住该身份，然后拒绝公共 Tracker 交接并要求显式 Tracker。下一次重试根据已知 private 状态禁止公共发现；Started 的收尾继续由原 prepare/session registry 负责。
- 增加按 info hash 记录的 metadata 来源数量及 peer 失败上下文，日志不输出 Tracker URL 或 payload。

本步改变旧“任何缓存都阻止 DHT、公共 Tracker 一律等待 metadata”的规则。未知身份时的公共查询只用于上述已允许公开发现的 trackerless 入口；带显式 Tracker/x.pe、已知 private 的隔离不变。纯 v2 metadata 仍使用独立入口，未在本步接入公共 Tracker sweep。不能保证 swarm 中一定存在在线且支持 ut_metadata 的供数 peer。

## 验证

新增来源分类测试、公共 Tracker 提前取得 metadata 的真实 TCP fixture、private 返回后及再次重试的拒绝、DHT 缓存存在时新 peer 取得 metadata，以及生产 prepare 路径的真实 UDP get_peers/announce 与 TCP metadata 联合测试。已有显式 Tracker/private 测试继续验证未扩大 DHT 回退范围。

元数据 bootstrap 24 项、metadata 相关 69 项定向测试通过。最终全量回归 1640 passed / 0 failed / 9 ignored（30 个结果组），严格 all-target Clippy、cargo fmt 与 git diff --check 通过。尚未提交或部署本步，未宣称目标公网任务已恢复。
