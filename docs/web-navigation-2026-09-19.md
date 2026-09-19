# Web Discovery 导航兼容修复

用户确认左侧 Discovery 点击后页面不切换。现场普通 /discovery 返回 200，RSC 请求经 307 后返回 200，HTML 引用的静态资源均返回 200。Web 历史日志出现 ERR_STREAM_UNABLE_TO_PIPE，但没有证据将其认定为此次导航故障根因。

console-layout.tsx 将品牌、桌面及移动端导航从 next/link 改为普通 a，使用浏览器文档导航，避开客户端路由状态。保留 href、aria-current 和认证流程；代价是切换页面会重新加载，未提交表单状态不会保留。

验证：lint、typecheck、build、test:production 均通过；生产测试首次因沙箱禁止本地监听失败，获准后通过。Debian 备份目录 /home/user/.local/opt/rbittorrent/backup-web-navigation-LMnoEH，同步 dist 与修改源文件后仅重启 Web。API/Web 均 active，下载服务 PID 910113 未变，线上 /discovery 输出原生导航链接并标记当前页。

浏览器扩展多次超时，原生页面读取为空白，未完成真实点击验收。用户已有页面需刷新后加载新版导航。未升级框架，未确认客户端路由内部根因。
