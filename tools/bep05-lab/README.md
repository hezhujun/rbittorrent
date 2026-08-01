# BEP 5 本地实战探针

这是手动运行的协议实战工具，不是 `cargo test` 测试 target；普通测试不会自动执行它。

运行：

```sh
cargo run --bin bep05-lab
```

探针只使用 `127.0.0.1`，不连接公网 bootstrap 节点。它在同一进程中启动一个
本地 DHT server 和两个独立 runtime：

1. runtime A 启动时以自身 node ID 向 seed 执行一次 `find_node`；
2. runtime A 发送 `get_peers`，取得 server 按来源 IP 签发的二进制 token；
3. runtime A 使用该 token 发送 `announce_peer`，公布 TCP 端口 `6881`；
4. runtime B 同样先执行启动 self `find_node`，再对相同 `info_hash` 发送 `get_peers`；
5. server 在 compact IPv4 `values` 中返回 `127.0.0.1:6881`；
6. 独立 UDP client 使用未由 server 签发的 token 公布端口 `6999`；
7. server 返回保留原 transaction ID 的 KRPC `203 Protocol Error`，peer store
   仍然只包含先前合法公布的 `127.0.0.1:6881`。

输出会展示查询节点数、token 数量、token 原始字节的十六进制表示、
announce 成功/失败列表、runtime B 最终发现的 peer，以及错误 token 的原始
KRPC 响应。最后两行出现 `PASS` 表示正向和负向流程均通过。
