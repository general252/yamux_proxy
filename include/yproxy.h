// yproxy —— 基于 cesanta/mongoose 构建的 WebSocket + Yamux 隧道客户端库。
//
// 该库连接到一个 WebSocket 端点，在其之上以“被动”模式运行 Yamux 会话
// （由远端对端打开流），校验每个被接受流的第一帧（"CONNECT tcp://host:port\r\n"），
// 拨号连接目标 TCP 地址，随后双向转发字节，直到某一端关闭。
#ifndef YPROXY_H
#define YPROXY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct yp_client yp_client;

// 投递给用户回调的事件。
typedef enum {
  YP_EV_CONNECTED = 0,    // WebSocket 握手完成，Yamux 会话可用
  YP_EV_DISCONNECTED,     // WebSocket 已关闭；所有流均已拆除
  YP_EV_STREAM_OPEN,      // 流已被接受，且目标 TCP 已连接
  YP_EV_STREAM_DATA,      // 从目标 TCP socket 收到的负载数据
  YP_EV_STREAM_CLOSE,     // 流已结束，.code 说明原因
  YP_EV_ERROR             // 非致命或致命错误，.message 包含详情
} yp_event_type;

// 在 YP_EV_STREAM_CLOSE 场景下通过 yp_event.code 上报的原因码。
enum {
  YP_CLOSE_NORMAL = 0,          // 对端发送了 FIN
  YP_CLOSE_TCP_CLOSED,          // 目标 TCP socket 先关闭
  YP_CLOSE_REMOTE_RST,          // 对端重置了该流
  YP_CLOSE_BAD_CONNECT,         // 首帧不是合法的 CONNECT 行
  YP_CLOSE_CONNECT_TIMEOUT,     // 未在规定时间内收到合法 CONNECT 行
  YP_CLOSE_TCP_CONNECT_FAILED,  // 拨号连接目标失败
  YP_CLOSE_SESSION_LOST,        // WebSocket/Yamux 会话已断开
  YP_CLOSE_OVERFLOW,            // 超出流控缓冲区上限
  YP_CLOSE_LOCAL_SHUTDOWN,      // yp_stop()/yp_destroy() 拆除了该流
  YP_CLOSE_PROTOCOL_ERROR       // Yamux 协议违规
};

typedef struct yp_event {
  yp_event_type type;
  uint32_t stream_id;  // 不属于任何流时为 0
  const char *target;  // 所属流的 "host:port" 文本；与会话级事件无关时为 NULL
  const uint8_t *data; // YP_EV_STREAM_DATA：负载数据，仅在回调期间有效
  size_t len;
  int code;            // STREAM_CLOSE 时为 YP_CLOSE_*，其他情况为 0
  const char *message; // ERROR/CLOSE 的可读详情，可能为 NULL
} yp_event;

typedef void (*yp_event_fn)(yp_client *client, const yp_event *ev,
                            void *userdata);

typedef struct yp_stats {
  uint64_t ws_bytes_in;    // 从 WebSocket 接收的字节数
  uint64_t ws_bytes_out;   // 发送到 WebSocket 的字节数
  uint64_t tcp_bytes_in;   // 从目标 socket 读取的字节数
  uint64_t tcp_bytes_out;  // 写入目标 socket 的字节数
  uint64_t streams_opened;
  uint64_t streams_closed;
  uint64_t reconnects;
  uint64_t connect_errors;
  uint32_t rtt_ms;  // 最近一次 Yamux PING 的往返时延
} yp_stats;

typedef struct yp_config {
  // ws://host:port/path 或 wss://host:port/path。必填。
  const char *ws_url;
  // 追加到升级请求中的额外 HTTP 头。每个头都必须以
  // "\r\n" 结尾（例如 "Authorization: Bearer x\r\n"）。可选。
  const char *ws_headers;
  // TLS（仅在以 -DMG_TLS != MG_TLS_NONE 构建时才有意义）。
  const char *tls_ca_pem;       // PEM 证书包；NULL 表示未提供
  bool tls_skip_verify;         // 禁用证书/主机名校验
  // 保活/存活检测。0 表示禁用对应的定时器。
  uint32_t ws_ping_interval_ms;     // 默认 15000
  uint32_t yamux_ping_interval_ms;  // 默认 20000
  uint32_t idle_timeout_ms;         // 默认 60000（完全没有入站帧）
  // 重连策略。reconnect_max_ms == 0 表示禁用自动重连。
  uint32_t reconnect_min_ms;  // 默认 1000
  uint32_t reconnect_max_ms;  // 默认 30000
  uint32_t reconnect_jitter_ms;  // 默认 250
  // 超时与限制。
  uint32_t stream_open_timeout_ms;  // CONNECT 行必须按时到达，10000
  uint32_t tcp_connect_timeout_ms;  // 目标拨号超时，10000
  size_t max_connect_line;          // 默认 1024
  size_t max_frame_payload;         // 默认 1 MiB
  size_t max_stream_buffer;         // 默认 4 MiB（每个方向）
  size_t max_ws_message;            // 单条 WS 消息上限，默认 4 MiB
  uint32_t stream_window;           // 接收窗口，默认 256 KiB
  int max_streams;                  // 并发流数量，默认 256
  int log_level;                    // 0=error 1=warn 2=info 3=debug，默认 1
} yp_config;

// 用上文记录的默认值填充 cfg（ws_url 仍保持为 NULL）。
void yp_config_default(yp_config *cfg);

// 创建客户端。cfg 中的字符串会被复制，因此调用方可以释放它们。
// 内存分配失败或 cfg->ws_url 缺失时返回 NULL。
yp_client *yp_create(const yp_config *cfg, yp_event_fn fn, void *userdata);

// 停止一切活动（关闭流、关闭 WebSocket、释放 manager）。
// 不得在事件回调内部调用；在回调中请改为调用 yp_stop()。
void yp_destroy(yp_client *client);

// 启动客户端并请求立即建立连接。非阻塞。
// 成功返回 0；无法创建初始连接（例如内存不足或 URL 非法）时返回 -1。
int yp_start(yp_client *client);

// 执行一次事件循环迭代，最多等待 wait_ms 毫秒的 I/O（内部会做上限
// 截断，以保证心跳与重连的准确性）。嵌入已有事件循环时 0 是个合适的值。
void yp_poll(yp_client *client, int wait_ms);

// 阻塞式便捷封装：持续轮询，直到 yp_stop() 被调用或发生致命错误。
// 若在调用前已请求停止，则立即返回 0，不会建立连接。
int yp_run(yp_client *client);

// 请求关闭。可在信号处理函数或其他线程中安全调用。
void yp_stop(yp_client *client);

bool yp_is_connected(const yp_client *client);
int yp_stream_count(const yp_client *client);
// 最近一次错误消息，或空字符串。在下一次轮询前有效。
const char *yp_last_error(const yp_client *client);
void yp_get_stats(const yp_client *client, yp_stats *out);

#ifdef __cplusplus
}
#endif

#endif  // YPROXY_H
