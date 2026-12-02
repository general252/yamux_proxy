// Internal declarations shared by the yproxy implementation and its tests.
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
// Growable byte buffer used for stream reassembly and pacing.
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
// Yamux framing (protocol version 0)
// ---------------------------------------------------------------------------
#define YP_YM_HDR_LEN 12
#define YP_YM_VERSION 0
#define YP_YM_INIT_WINDOW (256u * 1024u)
#define YP_YM_IO_SIZE 16384u  // max payload pushed into a single DATA frame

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

// Returns 1 when a full frame is buffered (*frame_len = header + payload),
// 0 when more bytes are needed, -1 on a protocol violation.
int yp_ym_next_frame(const uint8_t *buf, size_t len, size_t max_payload,
                     struct yp_ym_hdr *hdr, size_t *frame_len);

// Mirror of hashicorp/yamux: a receiver only replenishes the window once at
// least half of it has been consumed, to keep WINDOW_UPDATE traffic low.
bool yp_ym_should_update_window(uint32_t consumed, uint32_t window);

// ---------------------------------------------------------------------------
// CONNECT line parsing: "CONNECT tcp://host:port\r\n"
// ---------------------------------------------------------------------------
// Returns 1 on a complete and valid line (host/port filled, *line_len set),
// 0 when more bytes are required, -1 when the line is invalid.
int yp_parse_connect(const uint8_t *buf, size_t len, size_t max_line,
                     char *host, size_t host_cap, uint16_t *port,
                     size_t *line_len);

// Exponential backoff helper: doubles cur, clamps into [min_ms, max_ms].
uint64_t yp_backoff_next(uint64_t cur, uint64_t min_ms, uint64_t max_ms);

// ---------------------------------------------------------------------------
// Client state
// ---------------------------------------------------------------------------
enum yp_stream_state {
  YP_ST_WAIT_CONNECT = 0,  // waiting for the CONNECT line
  YP_ST_TCP_CONNECTING,    // CONNECT accepted, dialing the target
  YP_ST_PROXYING,          // relaying bytes
  YP_ST_CLOSING            // teardown in progress
};

struct yp_stream {
  struct yp_stream *next;
  yp_client *client;
  uint32_t id;
  struct mg_connection *tcp;
  enum yp_stream_state state;
  struct yp_buf head;   // CONNECT line accumulator
  struct yp_buf to_tcp; // WS -> TCP bytes waiting for socket writability
  struct yp_buf to_ws;  // TCP -> WS bytes waiting for the peer window
  uint32_t recv_window;   // bytes the peer may still send on this stream
  uint32_t consumed;      // bytes handed to TCP but not yet acknowledged
  uint32_t send_window;   // bytes we may still send to the peer
  uint64_t connect_deadline_ms;
  char target[192];
};

struct yp_client {
  yp_config cfg;
  char *ws_url;
  char *ws_headers;

  struct mg_mgr mgr;
  struct mg_connection *ws;
  struct yp_stream *streams;
  int stream_count;

  yp_event_fn on_event;
  void *userdata;

  struct yp_buf rx;  // Yamux byte stream reassembled from WS messages
  char err[256];
  yp_stats stats;

  volatile int started;
  volatile int stop_requested;
  int connected;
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

#endif  // YP_INTERNAL_H
