#include "yp_internal.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#define YP_TCP_HIGH_WATER (256u * 1024u)  // 超过该水位后停止向 mongoose 喂数据

static void stream_destroy(yp_client *c, struct yp_stream *s, int code,
                           const char *message);
static void stream_destroy_ex(yp_client *c, struct yp_stream *s, int code,
                              const char *message, struct mg_connection *self);
static void stream_fail(yp_client *c, struct yp_stream *s, int code,
                        const char *message);
static void stream_fail_ex(yp_client *c, struct yp_stream *s, int code,
                           const char *message, struct mg_connection *self);
static void session_fail(yp_client *c, const char *reason);
static bool client_connect(yp_client *c);
static void client_tick(yp_client *c);

// ---------------------------------------------------------------------------
// 小型辅助函数
// ---------------------------------------------------------------------------
static char *yp_strdup(const char *s) {
  size_t n;
  char *p;
  if (s == NULL) return NULL;
  n = strlen(s) + 1;
  p = (char *) malloc(n);
  if (p != NULL) memcpy(p, s, n);
  return p;
}

static void emit_event(yp_client *c, yp_event_type type, uint32_t stream_id,
                       const char *target, const uint8_t *data, size_t len,
                       int code, const char *message) {
  yp_event ev;
  if (c->on_event == NULL) return;
  memset(&ev, 0, sizeof(ev));
  ev.type = type;
  ev.stream_id = stream_id;
  ev.target = target;
  ev.data = data;
  ev.len = len;
  ev.code = code;
  ev.message = message;
  c->on_event(c, &ev, c->userdata);
}

static void err_set(yp_client *c, const char *message) {
  if (message == NULL) message = "";
  snprintf(c->err, sizeof(c->err), "%s", message);
}

// 在一条二进制 WebSocket 消息中发送恰好一个 Yamux 帧。
static bool ws_send_frame(yp_client *c, uint8_t type, uint16_t flags,
                          uint32_t stream_id, const void *payload,
                          uint32_t len) {
  uint8_t frame[YP_YM_HDR_LEN + YP_YM_IO_SIZE];
  size_t total;

  if (c->ws == NULL || !c->connected) return false;
  if (len > YP_YM_IO_SIZE) len = YP_YM_IO_SIZE;
  if (type != YP_YM_DATA) len = 0;
  if (len > 0 && payload == NULL) return false;
  yp_ym_encode(frame, type, flags, stream_id, len);
  total = YP_YM_HDR_LEN;
  if (len > 0 && payload != NULL) {
    memcpy(frame + YP_YM_HDR_LEN, payload, len);
    total += len;
  }
  {
    size_t sent = mg_ws_send(c->ws, frame, total, WEBSOCKET_OP_BINARY);
    if (sent != total) {
      // mg_ws_send 在内存不足时可能只写入部分字节；残留的半帧会破坏
      // 后续帧边界，因此直接判定该连接不可继续使用。
      yp_logf(c, 0, "websocket send failed (stream %u, %u/%u bytes)",
              stream_id, (unsigned) sent, (unsigned) total);
      c->ws->is_closing = 1;
      return false;
    }
  }
  c->stats.ws_bytes_out += total;
  return true;
}

// ---------------------------------------------------------------------------
// 流表
// ---------------------------------------------------------------------------
static struct yp_stream *stream_find(yp_client *c, uint32_t id) {
  struct yp_stream *s;
  for (s = c->streams; s != NULL; s = s->next) {
    if (s->id == id) return s;
  }
  return NULL;
}

static void stream_unlink(yp_client *c, struct yp_stream *s) {
  struct yp_stream **pp = &c->streams;
  while (*pp != NULL && *pp != s) pp = &(*pp)->next;
  if (*pp == s) *pp = s->next;
  if (c->stream_count > 0) c->stream_count--;
}

static struct yp_stream *stream_new(yp_client *c, uint32_t id) {
  struct yp_stream *s;
  uint64_t now = mg_millis();

  if (c->stream_count >= c->cfg.max_streams) {
    yp_logf(c, 1, "stream limit reached (%d), rejecting stream %u",
            c->cfg.max_streams, id);
    return NULL;
  }
  s = (struct yp_stream *) calloc(1, sizeof(*s));
  if (s == NULL) return NULL;
  s->client = c;
  s->id = id;
  s->state = YP_ST_WAIT_CONNECT;
  s->recv_window = c->cfg.stream_window;
  s->send_window = YP_YM_INIT_WINDOW;
  s->connect_deadline_ms = now + c->cfg.stream_open_timeout_ms;
  s->next = c->streams;
  c->streams = s;
  c->stream_count++;
  c->stats.streams_opened++;
  yp_logf(c, 2, "stream %u opened by peer (active=%d)", id, c->stream_count);
  return s;
}

static void stream_destroy_ex(yp_client *c, struct yp_stream *s, int code,
                              const char *message, struct mg_connection *self) {
  struct mg_connection *tcp;
  const char *target = s->target[0] != '\0' ? s->target : NULL;

  stream_unlink(c, s);
  c->stats.streams_closed++;
  tcp = s->tcp;
  s->tcp = NULL;
  if (tcp != NULL) {
    tcp->fn_data = NULL;  // 避免用已释放的流重入回调
    if (tcp == self) {
      // 该连接正在被 mongoose 派发，立即释放会导致 UAF；
      // 交给 mongoose 在本轮循环末尾安全关闭。
      tcp->is_closing = 1;
    } else {
      mg_close_conn(tcp);
    }
  }
  yp_logf(c, 2, "stream %u closed (code=%d%s%s)", s->id, code,
          message != NULL ? ", " : "", message != NULL ? message : "");
  emit_event(c, YP_EV_STREAM_CLOSE, s->id, target, NULL, 0, code, message);
  yp_buf_free(&s->head);
  yp_buf_free(&s->to_tcp);
  yp_buf_free(&s->to_ws);
  free(s);
}

static void stream_destroy(yp_client *c, struct yp_stream *s, int code,
                           const char *message) {
  stream_destroy_ex(c, s, code, message, NULL);
}

// 拒绝一个流：先用 RST 通知对端，然后释放本地状态。
static void stream_fail_ex(yp_client *c, struct yp_stream *s, int code,
                           const char *message, struct mg_connection *self) {
  ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_RST, s->id, NULL, 0);
  stream_destroy_ex(c, s, code, message, self);
}

static void stream_fail(yp_client *c, struct yp_stream *s, int code,
                        const char *message) {
  stream_fail_ex(c, s, code, message, NULL);
}

// ---------------------------------------------------------------------------
// WS -> TCP 方向
// ---------------------------------------------------------------------------
static void flush_to_tcp(struct yp_stream *s) {
  yp_client *c = s->client;
  struct mg_connection *tcp = s->tcp;

  while (tcp != NULL && s->to_tcp.len > 0 && tcp->send.len < YP_TCP_HIGH_WATER) {
    size_t n = s->to_tcp.len;
    if (n > YP_YM_IO_SIZE) n = YP_YM_IO_SIZE;
    if (!mg_send(tcp, s->to_tcp.buf, n)) break;
    yp_buf_consume(&s->to_tcp, n);
    s->consumed += (uint32_t) n;
    c->stats.tcp_bytes_out += n;
  }
  if (s->consumed > 0 && yp_ym_should_update_window(s->consumed, c->cfg.stream_window)) {
    uint32_t delta = s->consumed;
    if (ws_send_frame(c, YP_YM_WINDOW_UPDATE, 0, s->id, NULL, delta)) {
      s->consumed = 0;
      s->recv_window += delta;
    }
  }
}

// ---------------------------------------------------------------------------
// TCP -> WS 方向
// ---------------------------------------------------------------------------
// 返回 1 表示该流已在内部被销毁，调用方必须立即停止使用 s。
static int pump_tcp_to_ws(struct yp_stream *s, bool final,
                          struct mg_connection *self) {
  yp_client *c = s->client;
  struct mg_connection *tcp = s->tcp;

  while (tcp != NULL && tcp->recv.len > 0 && s->send_window > 0) {
    size_t n = tcp->recv.len;
    if (n > YP_YM_IO_SIZE) n = YP_YM_IO_SIZE;
    if (n > s->send_window) n = s->send_window;
    if (!ws_send_frame(c, YP_YM_DATA, 0, s->id, tcp->recv.buf, (uint32_t) n)) {
      break;
    }
    s->send_window -= (uint32_t) n;
    c->stats.tcp_bytes_in += n;
    mg_iobuf_del(&tcp->recv, 0, n);
  }
  if (tcp != NULL && tcp->recv.len > c->cfg.max_stream_buffer) {
    yp_logf(c, 0, "stream %u overflow: %u bytes pending for peer", s->id,
            (unsigned) tcp->recv.len);
    stream_fail_ex(c, s, YP_CLOSE_OVERFLOW,
                   "peer window stalled, buffer limit hit", self);
    return 1;
  }
  if (final && tcp != NULL && tcp->recv.len > 0) {
    yp_logf(c, 1, "stream %u dropping %u bytes at teardown", s->id,
            (unsigned) tcp->recv.len);
  }
  return 0;
}

// ---------------------------------------------------------------------------
// 目标 TCP 连接
// ---------------------------------------------------------------------------
static void tcp_event_handler(struct mg_connection *conn, int ev, void *ev_data) {
  struct yp_stream *s = (struct yp_stream *) conn->fn_data;
  yp_client *c;
  char msg[160];

  if (s == NULL) return;  // 该流已被拆除
  c = s->client;

  switch (ev) {
    case MG_EV_CONNECT:
      if (s->state != YP_ST_TCP_CONNECTING) break;
      if (s->tcp == NULL) {
        // mg_connect() 在目标立即可达时会同步派发本事件，而此时
        // stream_dial() 尚未拿到连接指针；由它返回后补做收尾。
        s->tcp_connect_ready = 1;
        break;
      }
      s->state = YP_ST_PROXYING;
      s->connect_deadline_ms = 0;
      yp_logf(c, 2, "stream %u connected to %s", s->id, s->target);
      emit_event(c, YP_EV_STREAM_OPEN, s->id, s->target, NULL, 0, 0, NULL);
      flush_to_tcp(s);
      break;
    case MG_EV_READ:
      (void) pump_tcp_to_ws(s, false, conn);
      break;
    case MG_EV_WRITE:
      flush_to_tcp(s);
      break;
    case MG_EV_POLL:
      flush_to_tcp(s);
      break;
    case MG_EV_ERROR:
      snprintf(msg, sizeof(msg), "target %s: %s", s->target,
               ev_data != NULL ? (const char *) ev_data : "error");
      err_set(c, msg);
      yp_logf(c, 0, "stream %u %s", s->id, msg);
      emit_event(c, YP_EV_ERROR, s->id, s->target, NULL, 0, 0, msg);
      break;
    case MG_EV_CLOSE: {
      int code = YP_CLOSE_TCP_CLOSED;
      const char *why = "target closed";
      bool failed = false;

      if (s->state == YP_ST_CLOSING) {
        code = YP_CLOSE_NORMAL;
        why = "peer closed";
      } else if (s->state == YP_ST_TCP_CONNECTING) {
        failed = true;
      } else {
        if (pump_tcp_to_ws(s, true, conn) == 1) return;  // 流已销毁
        ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_FIN, s->id, NULL, 0);
      }
      // 该连接已经消失：绝不要对其调用 mg_close_conn()。
      s->tcp = NULL;
      conn->fn_data = NULL;
      if (failed) {
        stream_fail_ex(c, s, YP_CLOSE_TCP_CONNECT_FAILED,
                       "target connect failed", conn);
      } else {
        stream_destroy_ex(c, s, code, why, conn);
      }
      break;
    }
    default:
      break;
  }
}

static bool stream_dial(struct yp_stream *s, const char *host, uint16_t port) {
  yp_client *c = s->client;
  char url[256];
  struct mg_connection *tcp;

  if (strlen(host) + 16 >= sizeof(url)) return false;
  snprintf(s->target, sizeof(s->target), "%s:%u", host, (unsigned) port);
  snprintf(url, sizeof(url), "tcp://%s:%u", host, (unsigned) port);

  // 必须先进入 CONNECTING 状态：目标立即可达时 mg_connect() 会同步
  // 派发 MG_EV_CONNECT，回调依赖该状态判断是否接受连接。
  s->state = YP_ST_TCP_CONNECTING;
  s->tcp_connect_ready = 0;
  s->connect_deadline_ms = mg_millis() + c->cfg.tcp_connect_timeout_ms;
  tcp = mg_connect(&c->mgr, url, tcp_event_handler, s);
  if (tcp == NULL) return false;
  s->tcp = tcp;
  yp_logf(c, 2, "stream %u dialing %s", s->id, url);

  if (s->tcp_connect_ready) {
    // 连接事件已在 mg_connect() 内部同步到达，这里补做正常收尾。
    s->tcp_connect_ready = 0;
    s->state = YP_ST_PROXYING;
    s->connect_deadline_ms = 0;
    yp_logf(c, 2, "stream %u connected to %s", s->id, s->target);
    emit_event(c, YP_EV_STREAM_OPEN, s->id, s->target, NULL, 0, 0, NULL);
    flush_to_tcp(s);
  }
  return true;
}

// ---------------------------------------------------------------------------
// CONNECT 行处理
// ---------------------------------------------------------------------------
// CONNECT 行被接受时返回 true（该流继续存活）。
static bool handle_connect_line(yp_client *c, struct yp_stream *s) {
  char host[128];
  uint16_t port = 0;
  size_t line_len = 0;
  int rc = yp_parse_connect(s->head.buf, s->head.len, c->cfg.max_connect_line,
                            host, sizeof(host), &port, &line_len);

  if (rc == 0) return true;  // 行尚未完整，继续等待后续字节
  if (rc < 0) {
    yp_logf(c, 0, "stream %u invalid CONNECT frame", s->id);
    emit_event(c, YP_EV_ERROR, s->id, NULL, NULL, 0, 0,
               "invalid CONNECT frame");
    stream_fail(c, s, YP_CLOSE_BAD_CONNECT, "invalid CONNECT frame");
    return false;
  }
  // 该行之后的内容已经属于隧道负载。
  yp_buf_consume(&s->head, line_len);
  s->consumed += (uint32_t) line_len;  // CONNECT 行本身也计入已消耗
  if (s->head.len > 0) {
    if (!yp_buf_append(&s->to_tcp, s->head.buf, s->head.len)) {
      stream_fail(c, s, YP_CLOSE_OVERFLOW, "out of memory");
      return false;
    }
    yp_buf_consume(&s->head, s->head.len);
  }
  yp_logf(c, 2, "stream %u CONNECT accepted: %s:%u", s->id, host,
          (unsigned) port);
  if (!stream_dial(s, host, port)) {
    stream_fail(c, s, YP_CLOSE_TCP_CONNECT_FAILED,
                "cannot create target connection");
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Yamux 帧处理
// ---------------------------------------------------------------------------
// 确认由对端发起的流，并在配置了更大窗口时，
// 在同一帧中通告额外的窗口额度。
static bool stream_accept(yp_client *c, struct yp_stream *s) {
  uint32_t extra = 0;
  if (c->cfg.stream_window > YP_YM_INIT_WINDOW) {
    extra = c->cfg.stream_window - YP_YM_INIT_WINDOW;
  }
  return ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_ACK, s->id, NULL, extra);
}

static void handle_data_frame(yp_client *c, const struct yp_ym_hdr *h,
                              const uint8_t *payload) {
  struct yp_stream *s = stream_find(c, h->stream_id);

  if (h->stream_id == 0) {
    session_fail(c, "yamux DATA on stream 0");
    return;
  }
  if (s == NULL) {
    if ((h->flags & YP_YM_SYN) == 0) {
      // 针对已被我们丢弃的流迟到的帧。
      ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_RST, h->stream_id, NULL, 0);
      return;
    }
    s = stream_new(c, h->stream_id);
    if (s == NULL) {
      ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_RST, h->stream_id, NULL, 0);
      return;
    }
    // 确认该流。额外的窗口（若有）也在此处通告。
    if (!stream_accept(c, s)) return;
  } else if ((h->flags & YP_YM_SYN) != 0) {
    session_fail(c, "duplicate SYN on existing stream");
    return;
  }
  if (h->length > s->recv_window) {
    yp_logf(c, 0, "stream %u receive window exceeded (%u > %u)", s->id,
            h->length, s->recv_window);
    stream_fail(c, s, YP_CLOSE_PROTOCOL_ERROR, "receive window exceeded");
    return;
  }
  s->recv_window -= h->length;

  if (s->state == YP_ST_WAIT_CONNECT) {
    if (!yp_buf_append(&s->head, payload, h->length)) {
      stream_fail(c, s, YP_CLOSE_OVERFLOW, "out of memory");
      return;
    }
    if (!handle_connect_line(c, s)) return;
  } else if (s->state != YP_ST_CLOSING) {
    if (!yp_buf_append(&s->to_tcp, payload, h->length)) {
      stream_fail(c, s, YP_CLOSE_OVERFLOW, "out of memory");
      return;
    }
    flush_to_tcp(s);
    if (h->length > 0) {
      emit_event(c, YP_EV_STREAM_DATA, s->id, s->target, payload, h->length, 0,
                 NULL);
    }
  }

  if ((h->flags & YP_YM_FIN) != 0 && s->state != YP_ST_CLOSING) {
    struct mg_connection *tcp = s->tcp;
    yp_logf(c, 2, "stream %u FIN from peer", s->id);
    flush_to_tcp(s);
    if (tcp != NULL) {
      s->state = YP_ST_CLOSING;
      tcp->is_draining = 1;  // 冲刷后关闭，由 MG_EV_CLOSE 释放该流
    } else {
      stream_destroy(c, s, YP_CLOSE_NORMAL, "peer closed");
    }
  }
}

static void handle_window_frame(yp_client *c, const struct yp_ym_hdr *h) {
  struct yp_stream *s = stream_find(c, h->stream_id);

  if (s == NULL) {
    // 对端也可能用携带 SYN 的 WINDOW_UPDATE 来打开流。
    if ((h->flags & YP_YM_SYN) == 0 || h->stream_id == 0) return;
    s = stream_new(c, h->stream_id);
    if (s == NULL) {
      ws_send_frame(c, YP_YM_WINDOW_UPDATE, YP_YM_RST, h->stream_id, NULL, 0);
      return;
    }
    if (!stream_accept(c, s)) return;
  }

  if ((h->flags & YP_YM_RST) != 0) {
    stream_destroy(c, s, YP_CLOSE_REMOTE_RST, "peer reset");
    return;
  }
  // 先更新发送窗口，再处理 FIN；任何销毁分支之后都不得再访问 s。
  if (h->length > 0) {
    uint32_t next = s->send_window + h->length;
    s->send_window = next < s->send_window ? 0xffffffffu : next;
  }
  if ((h->flags & YP_YM_FIN) != 0) {
    struct mg_connection *tcp = s->tcp;
    flush_to_tcp(s);
    if (tcp != NULL) {
      s->state = YP_ST_CLOSING;
      tcp->is_draining = 1;
    } else {
      stream_destroy(c, s, YP_CLOSE_NORMAL, "peer closed");
      return;
    }
  }
  if (h->length > 0 && s->tcp != NULL) {
    (void) pump_tcp_to_ws(s, false, NULL);
  }
}

static void handle_ping_frame(yp_client *c, const struct yp_ym_hdr *h) {
  if ((h->flags & YP_YM_ACK) != 0) {
    uint64_t now = mg_millis();
    if (c->ym_ping_sent_ms > 0 && now >= c->ym_ping_sent_ms) {
      c->stats.rtt_ms = (uint32_t) (now - c->ym_ping_sent_ms);
      yp_logf(c, 3, "yamux ping rtt %u ms", c->stats.rtt_ms);
    }
    return;
  }
  ws_send_frame(c, YP_YM_PING, YP_YM_ACK, 0, NULL, h->length);
}

static void handle_frame(yp_client *c, const struct yp_ym_hdr *h,
                         const uint8_t *payload) {
  switch (h->type) {
    case YP_YM_DATA:
      handle_data_frame(c, h, payload);
      break;
    case YP_YM_WINDOW_UPDATE:
      handle_window_frame(c, h);
      break;
    case YP_YM_PING:
      handle_ping_frame(c, h);
      break;
    case YP_YM_GOAWAY:
      yp_logf(c, 1, "yamux go away received (code=%u)", h->length);
      session_fail(c, "yamux session closed by peer");
      break;
    default:
      break;
  }
}

static void ws_feed(yp_client *c, const uint8_t *data, size_t len) {
  size_t off = 0;

  if (c->abort_session) {
    c->rx.len = 0;
    return;
  }
  if (len > 0 && c->cfg.max_ws_message > 0 &&
      len > c->cfg.max_ws_message) {
    session_fail(c, "websocket message exceeds configured limit");
    return;
  }
  if (len > 0 && !yp_buf_append(&c->rx, data, len)) {
    session_fail(c, "out of memory buffering websocket data");
    return;
  }
  while (off < c->rx.len) {
    struct yp_ym_hdr h;
    size_t frame_len = 0;
    const uint8_t *payload;
    int rc = yp_ym_next_frame(c->rx.buf + off, c->rx.len - off,
                              c->cfg.max_frame_payload, &h, &frame_len);
    if (rc == 0) break;
    if (rc < 0) {
      yp_logf(c, 0, "yamux framing error at offset %u", (unsigned) off);
      ws_send_frame(c, YP_YM_GOAWAY, 0, 0, NULL, YP_GOAWAY_PROTO);
      session_fail(c, "yamux protocol error");
      c->rx.len = 0;
      return;
    }
    payload = frame_len > YP_YM_HDR_LEN ? c->rx.buf + off + YP_YM_HDR_LEN : NULL;
    handle_frame(c, &h, payload);
    off += frame_len;
    if (c->ws == NULL || c->abort_session) {
      // 会话已失败或被拆除：丢弃剩余字节，避免继续分配资源或新建流。
      c->rx.len = 0;
      return;
    }
  }
  yp_buf_consume(&c->rx, off);
}

// ---------------------------------------------------------------------------
// 会话生命周期
// ---------------------------------------------------------------------------
static void close_all_streams(yp_client *c, int code, const char *reason) {
  while (c->streams != NULL) {
    stream_destroy(c, c->streams, code, reason);
  }
}

static void session_fail(yp_client *c, const char *reason) {
  err_set(c, reason);
  yp_logf(c, 0, "session failure: %s", reason);
  emit_event(c, YP_EV_ERROR, 0, NULL, NULL, 0, 0, reason);
  c->abort_session = 1;
  if (c->ws != NULL) c->ws->is_closing = 1;
}

static void schedule_reconnect(yp_client *c) {
  uint32_t rnd = 0;
  uint64_t jitter;

  if (!c->started || c->stop_requested) return;
  if (c->cfg.reconnect_max_ms == 0) return;
  if (c->backoff_ms == 0) {
    c->backoff_ms = c->cfg.reconnect_min_ms;
  } else {
    c->backoff_ms =
        yp_backoff_next(c->backoff_ms, c->cfg.reconnect_min_ms,
                        c->cfg.reconnect_max_ms);
  }
  mg_random(&rnd, sizeof(rnd));
  jitter = c->cfg.reconnect_jitter_ms > 0
               ? (uint64_t) rnd % (c->cfg.reconnect_jitter_ms + 1)
               : 0;
  c->next_reconnect_ms = mg_millis() + c->backoff_ms + jitter;
  yp_logf(c, 2, "reconnect scheduled in %" PRIu64 " ms (backoff %" PRIu64 ")",
          c->backoff_ms + jitter, c->backoff_ms);
}

static void ws_tick(yp_client *c) {
  uint64_t now = mg_millis();
  struct mg_connection *ws = c->ws;

  if (ws == NULL || !c->connected || ws->is_closing) return;

  if (c->cfg.ws_ping_interval_ms > 0 &&
      now - c->last_ws_ping_ms >= c->cfg.ws_ping_interval_ms) {
    if (mg_ws_send(ws, "", 0, WEBSOCKET_OP_PING) > 0) {
      c->last_ws_ping_ms = now;
      yp_logf(c, 3, "ws ping sent");
    }
  }
  if (c->cfg.yamux_ping_interval_ms > 0 &&
      now - c->last_ym_ping_ms >= c->cfg.yamux_ping_interval_ms) {
    c->ping_seq++;
    if (ws_send_frame(c, YP_YM_PING, YP_YM_SYN, 0, NULL, c->ping_seq)) {
      c->last_ym_ping_ms = now;
      c->ym_ping_sent_ms = now;
      yp_logf(c, 3, "yamux ping %u sent", c->ping_seq);
    }
  }
  if (c->cfg.idle_timeout_ms > 0 &&
      now - c->last_rx_ms >= c->cfg.idle_timeout_ms) {
    yp_logf(c, 0, "no traffic for %u ms, dropping connection",
            c->cfg.idle_timeout_ms);
    mg_error(ws, "idle timeout");
  }
}

static void ws_event_handler(struct mg_connection *conn, int ev, void *ev_data) {
  yp_client *c = (yp_client *) conn->fn_data;
  if (c == NULL) return;

  switch (ev) {
    case MG_EV_CONNECT:
      if (c->ws_url != NULL &&
          (strncmp(c->ws_url, "wss://", 6) == 0 ||
           strncmp(c->ws_url, "https://", 8) == 0)) {
        struct mg_tls_opts opts;
        memset(&opts, 0, sizeof(opts));
        opts.name = mg_url_host(c->ws_url);
        if (c->tls_ca_pem != NULL) opts.ca = mg_str(c->tls_ca_pem);
        opts.skip_verification = c->cfg.tls_skip_verify;
        mg_tls_init(conn, &opts);
      }
      break;
    case MG_EV_WS_OPEN: {
      c->connected = 1;
      c->abort_session = 0;
      if (c->had_connection) c->stats.reconnects++;
      c->had_connection = 1;
      c->backoff_ms = 0;
      c->next_reconnect_ms = 0;
      c->last_rx_ms = mg_millis();
      c->last_ws_ping_ms = c->last_rx_ms;
      c->last_ym_ping_ms = c->last_rx_ms;
      c->rx.len = 0;
      yp_logf(c, 1, "websocket connected to %s", c->ws_url);
      emit_event(c, YP_EV_CONNECTED, 0, NULL, NULL, 0, 0, NULL);
      break;
    }
    case MG_EV_WS_MSG: {
      struct mg_ws_message *wm = (struct mg_ws_message *) ev_data;
      if (wm == NULL) break;
      c->last_rx_ms = mg_millis();
      c->stats.ws_bytes_in += wm->data.len;
      ws_feed(c, (const uint8_t *) wm->data.buf, wm->data.len);
      break;
    }
    case MG_EV_WS_CTL:
      c->last_rx_ms = mg_millis();
      break;
    case MG_EV_ERROR: {
      char msg[256];
      snprintf(msg, sizeof(msg), "websocket: %s",
               ev_data != NULL ? (const char *) ev_data : "error");
      err_set(c, msg);
      yp_logf(c, 0, "%s", msg);
      emit_event(c, YP_EV_ERROR, 0, NULL, NULL, 0, 0, msg);
      break;
    }
    case MG_EV_CLOSE: {
      int was_connected;
      if (c->ws == conn) c->ws = NULL;
      was_connected = c->connected;
      c->connected = 0;
      c->abort_session = 0;
      c->rx.len = 0;
      if (was_connected) {
        yp_logf(c, 1, "websocket disconnected");
        close_all_streams(c, YP_CLOSE_SESSION_LOST, "session lost");
        emit_event(c, YP_EV_DISCONNECTED, 0, NULL, NULL, 0, 0, NULL);
      } else {
        c->stats.connect_errors++;
        yp_logf(c, 1, "websocket closed before handshake completed");
      }
      schedule_reconnect(c);
      break;
    }
    case MG_EV_POLL:
      ws_tick(c);
      break;
    default:
      break;
  }
}

static bool client_connect(yp_client *c) {
  struct mg_connection *ws;
  uint64_t now;

  if (c->stop_requested || c->ws != NULL) return true;
  if (c->ws_headers != NULL && c->ws_headers[0] != '\0') {
    ws = mg_ws_connect(&c->mgr, c->ws_url, ws_event_handler, c, "%s",
                       c->ws_headers);
  } else {
    ws = mg_ws_connect(&c->mgr, c->ws_url, ws_event_handler, c, NULL);
  }
  if (ws == NULL) {
    yp_logf(c, 0, "cannot create websocket connection to %s", c->ws_url);
    c->stats.connect_errors++;
    schedule_reconnect(c);
    return false;
  }
  now = mg_millis();
  c->ws = ws;
  c->connected = 0;
  c->last_rx_ms = now;
  c->last_ws_ping_ms = now;
  c->last_ym_ping_ms = now;
  c->ym_ping_sent_ms = 0;
  yp_logf(c, 2, "connecting to %s", c->ws_url);
  return true;
}

static void client_tick(yp_client *c) {
  uint64_t now = mg_millis();
  struct yp_stream *s = c->streams;

  if (c->stop_requested) {
    if (c->ws != NULL) {
      struct mg_connection *ws = c->ws;
      int was_connected = c->connected;
      c->ws = NULL;
      c->connected = 0;
      ws->fn_data = NULL;
      ws->is_closing = 1;
      close_all_streams(c, YP_CLOSE_LOCAL_SHUTDOWN, "shutdown");
      if (was_connected) {
        emit_event(c, YP_EV_DISCONNECTED, 0, NULL, NULL, 0, 0, NULL);
      }
    }
    return;
  }
  if (c->ws == NULL && c->started && c->cfg.reconnect_max_ms > 0 &&
      now >= c->next_reconnect_ms) {
    client_connect(c);
  }
  while (s != NULL) {
    struct yp_stream *next = s->next;
    if (s->connect_deadline_ms > 0 && now >= s->connect_deadline_ms) {
      if (s->state == YP_ST_WAIT_CONNECT) {
        stream_fail(c, s, YP_CLOSE_CONNECT_TIMEOUT, "CONNECT frame timeout");
      } else if (s->state == YP_ST_TCP_CONNECTING) {
        stream_fail(c, s, YP_CLOSE_TCP_CONNECT_FAILED, "target connect timeout");
      }
    }
    s = next;
  }
}

// ---------------------------------------------------------------------------
// 公共 API
// ---------------------------------------------------------------------------
void yp_config_default(yp_config *cfg) {
  if (cfg == NULL) return;
  memset(cfg, 0, sizeof(*cfg));
  cfg->ws_ping_interval_ms = 15000;
  cfg->yamux_ping_interval_ms = 20000;
  cfg->idle_timeout_ms = 60000;
  cfg->reconnect_min_ms = 1000;
  cfg->reconnect_max_ms = 30000;
  cfg->reconnect_jitter_ms = 250;
  cfg->stream_open_timeout_ms = 10000;
  cfg->tcp_connect_timeout_ms = 10000;
  cfg->max_connect_line = 1024;
  cfg->max_frame_payload = 1024 * 1024;
  cfg->max_stream_buffer = 4 * 1024 * 1024;
  cfg->max_ws_message = 4 * 1024 * 1024;
  cfg->stream_window = YP_YM_INIT_WINDOW;
  cfg->max_streams = 256;
  cfg->log_level = 1;
}

yp_client *yp_create(const yp_config *cfg, yp_event_fn fn, void *userdata) {
  yp_client *c;

  if (cfg == NULL || cfg->ws_url == NULL || cfg->ws_url[0] == '\0') {
    return NULL;
  }
  c = (yp_client *) calloc(1, sizeof(*c));
  if (c == NULL) return NULL;

  c->cfg = *cfg;
  c->ws_url = yp_strdup(cfg->ws_url);
  c->ws_headers = yp_strdup(cfg->ws_headers);
  c->tls_ca_pem = yp_strdup(cfg->tls_ca_pem);
  c->on_event = fn;
  c->userdata = userdata;
  if (c->ws_url == NULL || (cfg->ws_headers != NULL && c->ws_headers == NULL) ||
      (cfg->tls_ca_pem != NULL && c->tls_ca_pem == NULL)) {
    free(c->ws_url);
    free(c->ws_headers);
    free(c->tls_ca_pem);
    free(c);
    return NULL;
  }

  // 对会破坏协议或内部记账的取值进行钳制。
  if (c->cfg.max_connect_line == 0) c->cfg.max_connect_line = 1024;
  if (c->cfg.max_frame_payload == 0) c->cfg.max_frame_payload = 1024 * 1024;
  if (c->cfg.max_stream_buffer == 0) c->cfg.max_stream_buffer = 4 * 1024 * 1024;
  if (c->cfg.max_ws_message == 0) c->cfg.max_ws_message = 4 * 1024 * 1024;
  if (c->cfg.stream_window < YP_YM_INIT_WINDOW) {
    c->cfg.stream_window = YP_YM_INIT_WINDOW;
  }
  if (c->cfg.max_streams <= 0) c->cfg.max_streams = 256;
  if (c->cfg.stream_open_timeout_ms == 0) c->cfg.stream_open_timeout_ms = 10000;
  if (c->cfg.tcp_connect_timeout_ms == 0) c->cfg.tcp_connect_timeout_ms = 10000;

  // 仅当宿主尚未自定义 mongoose 全局日志级别（仍为默认 DEBUG）时才按本库
  // 配置收敛，避免静默覆盖宿主的日志策略。
  if (mg_log_level == MG_LL_DEBUG) {
    mg_log_set(c->cfg.log_level >= 3 ? MG_LL_DEBUG : MG_LL_ERROR);
  }
  mg_mgr_init(&c->mgr);
  c->err[0] = '\0';
  return c;
}

void yp_destroy(yp_client *c) {
  if (c == NULL) return;
  if (c->ws != NULL) {
    struct mg_connection *ws = c->ws;
    c->ws = NULL;
    ws->fn_data = NULL;
    mg_close_conn(ws);
  }
  close_all_streams(c, YP_CLOSE_LOCAL_SHUTDOWN, "destroyed");
  yp_buf_free(&c->rx);
  mg_mgr_free(&c->mgr);
  free(c->ws_url);
  free(c->ws_headers);
  free(c->tls_ca_pem);
  free(c);
}

int yp_start(yp_client *c) {
  if (c == NULL) return -1;
  if (c->started) return 0;
  c->started = 1;
  c->stop_requested = 0;
  c->next_reconnect_ms = 0;
  if (!client_connect(c)) return -1;
  return 0;
}

void yp_poll(yp_client *c, int wait_ms) {
  if (c == NULL) return;
  if (wait_ms < 0) wait_ms = 0;
  if (wait_ms > 50) wait_ms = 50;
  client_tick(c);
  mg_mgr_poll(&c->mgr, wait_ms);
  client_tick(c);
}

int yp_run(yp_client *c) {
  if (c == NULL) return -1;
  if (c->stop_requested) return 0;  // 已在启动前被取消
  if (!c->started) {
    if (yp_start(c) != 0) return -1;
  }
  while (!c->stop_requested) {
    yp_poll(c, 50);
  }
  return 0;
}

void yp_stop(yp_client *c) {
  if (c != NULL) c->stop_requested = 1;
}

bool yp_is_connected(const yp_client *c) {
  return c != NULL && c->connected != 0;
}

int yp_stream_count(const yp_client *c) {
  return c != NULL ? c->stream_count : 0;
}

const char *yp_last_error(const yp_client *c) {
  return c != NULL ? c->err : "";
}

void yp_get_stats(const yp_client *c, yp_stats *out) {
  if (out == NULL) return;
  if (c == NULL) {
    memset(out, 0, sizeof(*out));
    return;
  }
  *out = c->stats;
}

#ifdef YP_TEST_HOOKS
struct yp_stream *yp_test_stream_new(yp_client *c, uint32_t id) {
  return c != NULL ? stream_new(c, id) : NULL;
}

void yp_test_feed(yp_client *c, const void *data, size_t len) {
  if (c != NULL) ws_feed(c, (const uint8_t *) data, len);
}
#endif
