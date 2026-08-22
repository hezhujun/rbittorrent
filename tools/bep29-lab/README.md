# BEP 29 WebTorrent uTP seeder

这个本地工具为 rbittorrent 的 uTP 互操作集成测试提供一个确定性的 WebTorrent seeder。它不会访问 DHT、LSD、tracker 或 NAT 映射服务，并复用 `tools/bep03-lab/node_modules` 中已经安装的 WebTorrent 与 `utp-native`，不需要再次安装依赖。

## 启动

传入一个专用临时目录；fixture 和 `.torrent` 都只会写入该目录：

```sh
lab_dir="$(mktemp -d)"
node tools/bep29-lab/seed-utp.mjs "$lab_dir"
```

默认 watchdog 为 120 秒。需要延长时可设置正整数毫秒值：

```sh
BEP29_LAB_TIMEOUT_MS=300000 node tools/bep29-lab/seed-utp.mjs "$lab_dir"
```

进程收到 `SIGINT` 或 `SIGTERM` 时会关闭 WebTorrent listener 并退出。若本机的可选 `utp-native` 模块不可用，脚本会在启动前以非零状态退出。

## JSON 输出契约

stdout 每行都是一个独立 JSON 对象。准备完成后首先输出：

```json
{"event":"ready","torrentPath":"/tmp/.../bep29-utp-fixture.torrent","sourcePath":"/tmp/.../bep29-utp-fixture.bin","port":49152,"infoHash":"...","sha256":"...","size":65573,"utpSupport":true}
```

fixture 固定为 65,573 字节，piece length 为 16 KiB。集成测试应使用 `port` 注入固定 peer，并使用 `torrentPath` 启动下载；完成后将下载结果与 `sourcePath` 或 `sha256` 对比。

每个完成 BitTorrent handshake 的连接都会输出：

```json
{"event":"wire","type":"utpIncoming","address":"127.0.0.1:54321"}
```

脚本会检查每条 wire 都是 `utpIncoming`；若出现 TCP 或其他 transport，会向 stderr 输出 `event=error` JSON 并以非零状态退出。这条断言应与 rbittorrent 的 `uTP-only` transport 策略一起使用，证明测试没有走 TCP fallback。

正常信号退出还会输出 `event=shutdown`。启动错误、transport 断言失败和 watchdog 超时写入 stderr：

```json
{"event":"error","message":"..."}
```
