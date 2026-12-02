# yproxy

基于 [cesanta/mongoose](https://github.com/cesanta/mongoose) 的 C 语言客户端库：在标准
WebSocket 连接之上承载 **Yamux v1** 多路复用，被动接收服务端发起的流，校验流首帧
`CONNECT tcp://host:port\r\n`，再连接目标 TCP 地址并做全双工转发。

mongoose 7.24 以单文件形式内置在 `third_party/mongoose/`，仓库自包含、构建无需联网。

## 目录结构

```
include/yproxy.h            对外 API（配置、事件、启动/轮询/停止、统计）
src/yp_internal.h           内部结构（缓冲区、Yamux 常量、流/客户端状态）
src/yp_util.c               缓冲区、Yamux 帧编解码、CONNECT 解析、退避、日志
src/yp_client.c             WebSocket 连接、Yamux 会话、流生命周期、TCP 转发
examples/yp_proxy_main.c    可直接运行的示例代理
tests/test_unit.c           单元测试 + 可选的真实服务端集成测试
CMakeLists.txt              跨平台构建
```

## 协议行为

1. **WebSocket 层**：`mg_ws_connect()` 发起标准握手，支持自定义握手头；启用 `MG_TLS`
   时自动对 `wss://` 走 TLS。所有 Yamux 帧放在**单个二进制 WS 消息**里发送；接收侧
   按字节流重组，因此服务端把多条帧合并或拆到多个消息里也能正确处理。
2. **Yamux 层**：实现 v1 帧头（版本/类型/标志/流 ID/长度，大端）、`DATA`、
   `WINDOW_UPDATE`、`PING`、`GO_AWAY`，以及 `SYN`/`ACK`/`FIN`/`RST` 标志。
   客户端只被动接受流（客户端的流 ID 为奇数、服务端为偶数，本库接受任意 ID）；
   每个流有 256 KiB 初始窗口，按"消耗过半才回补"的策略发送 `WINDOW_UPDATE`；
   发送方向严格遵守对端通告的窗口，窗口耗尽时暂停读取 TCP，形成端到端背压。
3. **首帧校验**：流建立后第一个 DATA 帧必须是严格格式
   `CONNECT tcp://host:port\r\n`（区分大小写、双引号外的空白不允许、必须 CRLF）。
   允许首帧分段到达，最多累积 `max_connect_line` 字节；超时或格式错误立刻回 `RST`。
4. **拨号目标**：目标地址完全取自 CONNECT 行解析出的 host:port，`192.168.6.66:9780`
   由服务端下发；换行之后的字节视为隧道载荷，直接转发给目标。
5. **全双工转发**：单线程事件循环内完成，天然保序、无额外拷贝队列；
   TCP→WS 受对端窗口约束，WS→TCP 受 mongoose 发送水位约束，
   两侧都设了单流缓冲上限（`max_stream_buffer`）防止内存无限增长。
6. **生命周期联动**：对端 `FIN` 时先冲刷待发数据再关闭 TCP；TCP 先关闭时发 `FIN`
   并释放流；`RST`/会话断开/停止时立即释放 TCP 连接、缓冲区与流表项。
7. **保活**：WS Ping（mongoose 自动回 Pong）与 Yamux PING 双通道，任一层超过
   `idle_timeout_ms` 无入向流量即判定链路失效并重连。
8. **重连**：指数退避（默认 1s → 2s → … → 30s，带抖动），每次重连都会新建 Yamux
   会话并清理旧会话遗留的全部流。

## 构建

```bash
cmake -S . -B build -G "MinGW Makefiles"    # Windows + MinGW；Linux 用默认生成器
cmake --build build -j
```

| CMake 选项 | 默认 | 说明 |
| --- | --- | --- |
| `YP_BUILD_TESTS` | ON | 构建 `yproxy_tests` |
| `YP_BUILD_EXAMPLES` | ON | 构建 `yp_proxy` 示例 |
| `YP_ENABLE_TLS` | OFF | 打开后定义 `MG_TLS=MG_TLS_OPENSSL` 并链接 OpenSSL，支持 `wss://` |

## 运行示例

```bash
# 位置参数：WS 地址（拨号目标由服务端 CONNECT 行下发）
./build/yp_proxy ws://127.0.0.1:8080/tunnel

# 或使用环境变量
YP_WS_URL=wss://server:443/tunnel \
YP_LOG_LEVEL=3 ./build/yp_proxy
```

环境变量：`YP_WS_URL`、`YP_WS_HEADERS`（如 `"Authorization: Bearer x\r\n"`）、
`YP_LOG_LEVEL`（0=error 1=warn 2=info 3=debug）。`SIGINT`/`SIGTERM` 会触发优雅停止。

## API 用法

```c
#include "yproxy.h"

static void on_event(yp_client *c, const yp_event *ev, void *ud) {
  switch (ev->type) {
    case YP_EV_CONNECTED:    /* WS+Yamux 就绪 */ break;
    case YP_EV_STREAM_OPEN:  /* ev->target 已连通 */ break;
    case YP_EV_STREAM_DATA:  /* 对端→目标的负载（ev->data/ev->len），仅回调内有效 */ break;
    case YP_EV_STREAM_CLOSE: /* ev->code 为 YP_CLOSE_* */ break;
    case YP_EV_ERROR:        /* ev->message */ break;
    case YP_EV_DISCONNECTED: /* 所有流已清理，等待重连 */ break;
  }
}

int main(void) {
  yp_config cfg;
  yp_config_default(&cfg);                    // 先取默认值，再按需覆盖
  cfg.ws_url = "ws://127.0.0.1:8080/tunnel";

  yp_client *c = yp_create(&cfg, on_event, NULL);
  if (!c) return 1;

  yp_run(c);          // 阻塞运行，直到 yp_stop() 或信号
  yp_destroy(c);
}
```

嵌入已有事件循环时改用分步接口：`yp_start()` → 循环里 `yp_poll(c, 0)` →
`yp_stop()` → `yp_destroy()`。`yp_stop()` 可从信号处理函数或其它线程调用。

常用查询：`yp_is_connected()`、`yp_stream_count()`、`yp_last_error()`、
`yp_get_stats()`（WS/TCP 收发字节数、流打开/关闭数、重连次数、PING RTT）。

### 主要配置项

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `ws_url` | 必填 | `ws://` 或 `wss://` 端点 |
| `ws_headers` | NULL | 追加到握手请求的 header，逐条以 `\r\n` 结尾 |
| `stream_window` | 256 KiB | 单流接收窗口（小于 256 KiB 会被抬升） |
| `max_streams` | 256 | 并发流上限，超出回 `RST` |
| `max_connect_line` | 1024 | 首帧 CONNECT 行最大长度 |
| `max_stream_buffer` | 4 MiB | 单流单方向积压上限，超出断开该流 |
| `max_ws_message` | 4 MiB | 单条 WebSocket 消息上限，超出判定会话失败 |
| `ws_ping_interval_ms` | 15000 | WS Ping 周期，0 关闭 |
| `yamux_ping_interval_ms` | 20000 | Yamux PING 周期，0 关闭 |
| `idle_timeout_ms` | 60000 | 无入向流量判定断线，0 关闭 |
| `reconnect_min_ms` / `reconnect_max_ms` | 1000 / 30000 | 指数退避区间，`max=0` 关闭自动重连 |
| `stream_open_timeout_ms` | 10000 | 等待合法 CONNECT 首帧的超时 |
| `tcp_connect_timeout_ms` | 10000 | 目标 TCP 连接超时 |

## 测试

```bash
./build/yproxy_tests.exe        # 或 ctest --test-dir build --output-on-failure
```

覆盖内容：Yamux 帧编解码与分片重组、窗口补充阈值、`CONNECT` 行解析（合法/分段/
错动词/错端口/裸 LF/IPv6/超长/host 溢出/行后载荷）、退避算法、
缓冲区边界、无服务端时的启动/停止/销毁资源安全，以及针对已修复缺陷的回归用例
（未拨号流收到 FIN 的释放路径、会话失败后停止解析、WS 消息上限、启动前停止）。

针对真实服务端的端到端测试默认跳过，设置环境变量后启用（会实际建立 WS 连接并等待
`CONNECTED` 事件，随后观察 5 秒内的流转发）：

```bash
YP_LIVE_WS_URL=wss://server:443/tunnel \
YP_LIVE_WS_HEADERS="Authorization: Bearer x\r\n" \
./build/yproxy_tests.exe
```

## 已知限制

- 本库只做"被动接受流"，不主动 `SYN`，不实现优先级/RTT 采样之外的 Yamux 可选特性。
- `FIN` 语义按需求实现为**关闭两侧**：收到 FIN 后把剩余数据冲入 TCP 并关闭连接，
  不做长时间半关闭等待。
- 未内置 mock 服务端（按约定集成测试对接真实服务端）。
- 事件回调运行在 poll 线程内，回调中可调用 `yp_stop()`，但不要调用 `yp_destroy()`。
- 在 `yp_start()` 之前调用 `yp_stop()` 会使随后的 `yp_run()` 立即返回 0，不建立连接。
- 本库不修改 mongoose 的全局日志级别；仅当宿主仍使用默认级别（`MG_LL_DEBUG`）时，
  才按 `log_level` 收敛为 ERROR/DEBUG。
