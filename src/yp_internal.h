// yproxy 实现及其测试共用的内部声明。
#ifndef YP_INTERNAL_H
#define YP_INTERNAL_H

#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "mongoose.h"
#include "yproxy.h"

// ---------------------------------------------------------------------------
// 用于流重组与限速的可增长字节缓冲区。
// ---------------------------------------------------------------------------
struct yp_buf {
  uint8_t *buf;
  size_t len;
  size_t cap;
};

void yp_buf_free(struct yp_buf *b);
bool yp_buf_reserve(struct yp_buf *b, size_t extra);
bool yp_buf_append(struct yp_buf *b, const void *data, size_t len);
void yp_buf_consume(struct yp_buf *b, size_t n);

// ---------------------------------------------------------------------------
// Yamux 分帧（协议版本 0）
// ---------------------------------------------------------------------------
#define YP_YM_HDR_LEN 12
#define YP_YM_VERSION 0
#define YP_YM_INIT_WINDOW (256u * 1024u)
#define YP_YM_IO_SIZE 16384u  // 压入单个 DATA 帧的最大负载长度

enum yp_ym_type {
  YP_YM_DATA = 0,
  YP_YM_WINDOW_UPDATE = 1,
  YP_YM_PING = 2,
  YP_YM_GOAWAY = 3
};

enum yp_ym_flag {
  YP_YM_SYN = 0x0001,
  YP_YM_ACK = 0x0002,
  YP_YM_FIN = 0x0004,
  YP_YM_RST = 0x0008
};

enum yp_ym_goaway {
  YP_GOAWAY_NORMAL = 0,
  YP_GOAWAY_PROTO = 1,
  YP_GOAWAY_INTERNAL = 2
};

struct yp_ym_hdr {
  uint8_t version;
  uint8_t type;
  uint16_t flags;
  uint32_t stream_id;
  uint32_t length;
};

void yp_ym_encode(uint8_t out[YP_YM_HDR_LEN], uint8_t type, uint16_t flags,
                  uint32_t stream_id, uint32_t length);
bool yp_ym_decode(const uint8_t in[YP_YM_HDR_LEN], struct yp_ym_hdr *hdr);

// 组装一个完整的帧（头部 + 负载）。只有 DATA 帧携带 `len` 字节负载；
// 其余类型的 `len` 是头部里的标量值（窗口增量、ping 值、go-away 码），
// 不产生任何负载字节。返回写入 out 的字节数，缓冲区不足或参数非法时返回 0。
size_t yp_ym_frame_build(uint8_t *out, size_t cap, uint8_t type, uint16_t flags,
                         uint32_t stream_id, const void *payload, uint32_t len);

// 缓冲区中已有一个完整帧（*frame_len = 头部 + 负载）时返回 1，
// 需要更多字节时返回 0，协议违规时返回 -1。
int yp_ym_next_frame(const uint8_t *buf, size_t len, size_t max_payload,
                     struct yp_ym_hdr *hdr, size_t *frame_len);

// 与 hashicorp/yamux 保持一致：接收方只有在窗口至少被消耗一半时才补充窗口，
// 以降低 WINDOW_UPDATE 流量。
bool yp_ym_should_update_window(uint32_t consumed, uint32_t window);

// ---------------------------------------------------------------------------
// CONNECT 行解析："CONNECT tcp://host:port\r\n"
// ---------------------------------------------------------------------------
// 行完整且合法时返回 1（已填充 host/port 并设置 *line_len），
// 需要更多字节时返回 0，行非法时返回 -1。
int yp_parse_connect(const uint8_t *buf, size_t len, size_t max_line,
                     char *host, size_t host_cap, uint16_t *port,
                     size_t *line_len);

// 指数退避辅助函数：将 cur 翻倍，并限制在 [min_ms, max_ms] 区间内。
uint64_t yp_backoff_next(uint64_t cur, uint64_t min_ms, uint64_t max_ms);

// ---------------------------------------------------------------------------
// 客户端状态
// ---------------------------------------------------------------------------
enum yp_stream_state {
  YP_ST_WAIT_CONNECT = 0,  // 等待 CONNECT 行
  YP_ST_TCP_CONNECTING,    // CONNECT 已接受，正在拨号目标
  YP_ST_PROXYING,          // 正在转发字节
  YP_ST_CLOSING            // 正在拆除
};

struct yp_stream {
  struct yp_stream *next;
  yp_client *client;
  uint32_t id;
  struct mg_connection *tcp;
  enum yp_stream_state state;
  struct yp_buf head;   // CONNECT 行累积缓冲区
  struct yp_buf to_tcp; // WS -> TCP 待发送字节，等待 socket 可写
  struct yp_buf to_ws;  // TCP -> WS 待发送字节，等待对端窗口
  uint32_t recv_window;   // 对端在此流上仍可发送的字节数
  uint32_t consumed;      // 已交给 TCP 但尚未确认的字节数
  uint32_t send_window;   // 我们仍可发送给对端的字节数
  uint64_t connect_deadline_ms;
  int tcp_connect_ready;  // mg_connect 期间同步到达了连接成功事件
  char target[192];
};

struct yp_client {
  yp_config cfg;
  char *ws_url;
  char *ws_headers;
  char *tls_ca_pem;

  struct mg_mgr mgr;
  struct mg_connection *ws;
  struct yp_stream *streams;
  int stream_count;

  yp_event_fn on_event;
  void *userdata;

  struct yp_buf rx;  // 从 WS 消息重组出的 Yamux 字节流
  char err[256];
  yp_stats stats;

  volatile int started;
  volatile int stop_requested;
  int connected;
  int abort_session;  // 会话已判定失败，停止解析后续帧
  int had_connection;
  uint64_t next_reconnect_ms;
  uint64_t backoff_ms;
  uint64_t last_rx_ms;
  uint64_t last_ws_ping_ms;
  uint64_t last_ym_ping_ms;
  uint64_t ym_ping_sent_ms;
  uint32_t ping_seq;
};

void yp_logf(const yp_client *client, int level, const char *fmt, ...);

#ifdef YP_TEST_HOOKS
// 仅供测试构建使用：直接驱动内部状态机，生产构建中不可见。
struct yp_stream *yp_test_stream_new(yp_client *client, uint32_t id);
void yp_test_feed(yp_client *client, const void *data, size_t len);
#endif

#endif  // YP_INTERNAL_H
