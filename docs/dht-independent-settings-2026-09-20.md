# DHT 配置与采集器解耦

旧 Web 的 Add node 按钮以 collector enabled 禁用，后端也必须取到 RunningDht 才接受添加。服务现在创建共享池后分别交给下载 Manager、采集器和手动 DHT 管理器。没有手动请求时保持惰性；显式添加时保留服务级 lease，避免空闲状态下请求结束即丢失刚验证的路由表。服务关闭后释放，不把节点写成静态引导配置。

POST /api/v1/dht/nodes 使用独立服务状态，旧 /api/v1/discovery/nodes 兼容相同处理器。保持认证、中间件、1 KiB 请求上限、四路验证、八秒 DNS/查询整体时限及原 find_node 入表检查。没有采集器、采集器关闭或停止后均不阻断 DHT；不会开启目录嗅探或 metadata worker。private torrent 发现策略不变。

Web 将表单拆为 DhtSettings，Settings 与 Discovery 均可访问，不依赖采集 snapshot、options 或 offline。按钮只按本次提交状态与空地址禁用；验证失败显示服务错误。

验证：服务 85 tests 通过，新增无 Collector API 验证、共享池身份和已验证路由保留、Collector Stop 后旧入口可用、ServiceDht shutdown 后拒绝请求。更新边界后再次通过两个 manual_node 定向测试。Web discovery 10 tests、lint/typecheck/build、test:production 通过；严格服务 Clippy 通过。首次本地 socket 测试因沙箱 PermissionDenied 失败，允许本地网络后通过。

Debian 已部署，运行 SHA-256 `df24f290da7af9c3e30810a94151abe250c7aeb6bfed80c30f4963dce89e8305`，PID 1098297。隔离真实 Linux 服务在 collector enabled=false 时通过本机 UDP find_node fixture 验证新旧两个节点接口，添加后采集仍关闭。正式服务 API/Web 健康，未认证请求仍 401，DEBUG 保留。

正式启动恢复清单与部署前 manifest + pending 并集一致，共 5 项：213bb2d74ba2ccd0424eb2a35436a1548c49176a、2977312862496cd7e596e431f6b71de92ef0b150、6394a8c1804740e59134e48d5ac1ea01dfc691ba、cc50d0cfda1b616b32742c35c25a3b36d1782cd2、cd55061a21e3ded54a0fbd1fa803e9e21a1bac70。手动停止原因保持。回滚备份 `/home/user/.local/opt/rbittorrent/backup-dht-independent-6y9k022t` 包含旧二进制、app/dist 与停机后的恢复状态。

尚未执行正式认证页面的浏览器点击验收；实际节点验证由同一 Linux 二进制的隔离 API/UDP fixture 完成，不宣称公网节点可达性或供数改善。本次提交包含 DHT 解耦及前一轮导航兼容修复。
