# Checkpoint 优化收尾：独立最终审查

结论：测量数据、预定取舍与当前生产源码无阻断；A+B保留、C撤回符合冻结计划。原始慢配对均保留，不能把通过中位数门槛表述为历史回退根因已解决、每次运行都提速或公网性能保证。未运行 Cargo、基准或修改仓库。

## 总量与验收

| 矩阵 | 全部运行 | 预热运行 | 验证内容 |
|---|---:|---:|---:|
| A+B 对69ce79b | 80 | 16 | 12.5 GiB |
| C 对A+B | 80 | 16 | 12.5 GiB |
| 最终main对历史global | 240 | 48 | 37.5 GiB |
| 最终long对历史global | 30 | 6 | 7.5 GiB |
| 合计 | 430 | 86 | 70 GiB |

总字节为75,161,927,680；344次正式运行、172个正式配对。每配置1对预热、4对正式，正式两种先后顺序各2对。70GiB包含预热和被否决C实验，不应称作“最终保留版正式性能样本70GiB”。

综合独立审计JSON已为passed，覆盖四矩阵、1993个输入文件。该审计自行重算fixture/session、配对与全部summary，并严格检查冻结源码HEAD/diff、binary/harness、构建记录。当前build-manifest SHA与该审计一致。CPU/RSS仍是保存的wait4观测，不是另一次内核计量；payload临时文件已清理，原始fixture独立校验声明和session字节是保留证据。

最终main：12个单任务配置的中位数之比变化−3.024544%～+4.290571%；12个四任务配置+6.776357%～+31.356203%，通过预定门槛。不能把长/短样本、不同任务数合成一个总提速百分比。

最终long（shared、单任务、256MiB、256KiB）：v1中位数之比+0.599600%、配对比中位数+0.445021%；hybrid分别+3.838090%/+3.838378%；v2分别+1.662545%/+1.679740%。三配置均通过−5%中位回退门槛。

## 必须保留的两项慢配对限制

1. main的v2/shared/单任务/1024KiB，iter3（228-after、229-before）为−20.192154%。该配置四对为−2.949046%、−0.670914%、+4.111904%、−20.192154%，三对下降；中位数之比+1.721%与配对比中位数−1.810%须并列，不能称该配置稳定改善。两端均一个成功session、accepted=committed=64MiB、fixture完成与payload验证全真。下载0.919975667→1.152738375秒，增加232.763ms；payload I/O累计增加104.016ms、checkpoint等待增加92.585ms。没有错误或重复accepted字节证据；timing off不能判定sync、锁或OS原因。

2. long的v1/shared/单任务/256KiB，iter2（020-before、021-after）为−9.077890%。两端均一个成功session、accepted=committed=256MiB、同一task ID、完成与payload验证全真。下载18.457659375→20.300518167秒，增加1.842859秒；checkpoint累计增加915.309ms、payload I/O增加897.412ms、lane减少0.049ms、shutdown增加2.912ms；整进程CPU减少202.842ms。以上不同scope/嵌套计时不能直接作为墙钟因果分解，更不能因慢样本直接声称CPU或sync瓶颈已证实。

## 撤回状态与保留回归

当前HEAD e5c1b8110f9c393353c97f9c0bfc5f1bc01220be。resource_lock.rs、checkpoint_store.rs仍与A+B提交49f540d逐字节相同，无try_write候选或私门scaffolding残留。C精确判据仅2/4单任务达到+2%，其中v1 isolated的+1.965255%不得四舍五入算通过。

保留的sidecar失败→重试→exact清位测试独立于C，真实验证manifest成功但sidecar失败不ACK、错误释放及恢复重试；合法mixed-scope Python解析也不表示生产保留C。最终生产为A+B，现存文档默认binary SHA与A+B相同。

## 文案检查范围

已重读更新后的报告：A+B表、C表、最终main和long表、430/86/344/70GiB总量、audit的1993项输入、两个比值口径、构建来源及不可推断边界均与数据一致；v1 long −9.078%与v2 main −20.192%的原始时序及限制已明确保留，没有发现数字错误或夸大。90次烟雾405MiB由72次360MiB加18次45MiB组成，与性能430次分开；系统采样也未混入性能统计。可以据此完成本轮有限范围验收，不宣称历史所有回退根因已修复。Rust/Clippy结果由主agent执行，本审查没有重跑或补报测试。

## 已核验输入SHA256

- `/tmp/rb-final-independent-audit.json`: `b07d0b27cfd0bc365e0ab1835157c0660d6c9686edc2bd70a35f1f70186d2b1c`
- `/tmp/rb-final-build-manifest.json`: `47211fea68ed6b7dd0bac746e5d37b2edb2bc911a04d5afefafbc81a72c95e15`
- `/tmp/rb-final-frozen-plan.md`: `ab7554f7b49e1a55b5712be8009609ea53b16940caeeafa46c7688c20bb0db5d`
- `/tmp/rb-final-main-metrics.md`: `827611340d04f95147f1d1b70cf5c036ef9406dab2b88c57fad8d3a0f8ea9ab5`
- `/tmp/rb-final-long-metrics.md`: `91a07687083ff70ff98218287b79a6ece0602cb7414d6cca824bb47d9290b4ee`
- `/tmp/rb-final-long-compare/metadata.json`: `8decaba0c87303310447439f2c84b5af19db77100d795b3148e3a1f46223b4e0`
- `/tmp/rb-final-long-compare/results.jsonl`: `f1cd6fb472487388f725e4f16f883f93376c7d879964615fdbc554ad75bb6dde`
- `/tmp/rb-final-long-compare/pairs.jsonl`: `c74a101596b99e226266d55394b159f772753c5a116cdc1a82e8bf112b051139`
- `/tmp/rb-final-long-compare/summary.json`: `7b72fb76110d97032f6ef325939fa8a68e00ffd379608e18b20358d83e3958a6`
- 本次重读的报告版本 `/home/user/rbittorrent/docs/checkpoint-optimization-closeout-2026-10-01.md`: `1a7e54d970c631b8ae2e6e3a9ce27422fafee25297b133bbbb5f310eb14fb017`
