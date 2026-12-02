#include "yp_internal.h"

#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

// ---------------------------------------------------------------------------
// Byte buffer
// ---------------------------------------------------------------------------
void yp_buf_free(struct yp_buf *b) {
  if (b == NULL) return;
  free(b->buf);
  b->buf = NULL;
  b->len = 0;
  b->cap = 0;
}

bool yp_buf_reserve(struct yp_buf *b, size_t extra) {
  size_t need, cap;
  uint8_t *p;
  if (b == NULL) return false;
  need = b->len + extra;
  if (need < b->len) return false;  // overflow
  if (need <= b->cap) return true;
  cap = b->cap == 0 ? 256 : b->cap;
  while (cap < need) {
    if (cap > (size_t) -1 / 2) return false;
    cap *= 2;
  }
  p = (uint8_t *) realloc(b->buf, cap);
  if (p == NULL) return false;
  b->buf = p;
  b->cap = cap;
  return true;
}

bool yp_buf_append(struct yp_buf *b, const void *data, size_t len) {
  if (b == NULL) return false;
  if (len == 0) return true;
  if (data == NULL) return false;
  if (!yp_buf_reserve(b, len)) return false;
  memcpy(b->buf + b->len, data, len);
  b->len += len;
  return true;
}

void yp_buf_consume(struct yp_buf *b, size_t n) {
  if (b == NULL || n == 0) return;
  if (n >= b->len) {
    b->len = 0;
    return;
  }
  memmove(b->buf, b->buf + n, b->len - n);
  b->len -= n;
}

// ---------------------------------------------------------------------------
// Yamux framing
// ---------------------------------------------------------------------------
static void put_u16(uint8_t *p, uint16_t v) {
  p[0] = (uint8_t) (v >> 8);
  p[1] = (uint8_t) v;
}

static void put_u32(uint8_t *p, uint32_t v) {
  p[0] = (uint8_t) (v >> 24);
  p[1] = (uint8_t) (v >> 16);
  p[2] = (uint8_t) (v >> 8);
  p[3] = (uint8_t) v;
}

static uint16_t get_u16(const uint8_t *p) {
  return (uint16_t) (((uint16_t) p[0] << 8) | p[1]);
}

static uint32_t get_u32(const uint8_t *p) {
  return ((uint32_t) p[0] << 24) | ((uint32_t) p[1] << 16) |
         ((uint32_t) p[2] << 8) | (uint32_t) p[3];
}

void yp_ym_encode(uint8_t out[YP_YM_HDR_LEN], uint8_t type, uint16_t flags,
                  uint32_t stream_id, uint32_t length) {
  out[0] = YP_YM_VERSION;
  out[1] = type;
  put_u16(out + 2, flags);
  put_u32(out + 4, stream_id);
  put_u32(out + 8, length);
}

bool yp_ym_decode(const uint8_t in[YP_YM_HDR_LEN], struct yp_ym_hdr *hdr) {
  if (in == NULL || hdr == NULL) return false;
  hdr->version = in[0];
  hdr->type = in[1];
  hdr->flags = get_u16(in + 2);
  hdr->stream_id = get_u32(in + 4);
  hdr->length = get_u32(in + 8);
  if (hdr->version != YP_YM_VERSION) return false;
  if (hdr->type > YP_YM_GOAWAY) return false;
  return true;
}

int yp_ym_next_frame(const uint8_t *buf, size_t len, size_t max_payload,
                     struct yp_ym_hdr *hdr, size_t *frame_len) {
  struct yp_ym_hdr h;
  size_t total;
  if (buf == NULL || hdr == NULL || frame_len == NULL) return -1;
  if (len < YP_YM_HDR_LEN) return 0;
  if (!yp_ym_decode(buf, &h)) return -1;
  // Only DATA frames carry a payload; every other type uses `length` as a
  // scalar value (window delta, ping value, go-away code).
  if (h.type == YP_YM_DATA) {
    if (h.length > max_payload) return -1;
    total = YP_YM_HDR_LEN + (size_t) h.length;
    if (len < total) return 0;
  } else {
    total = YP_YM_HDR_LEN;
  }
  *hdr = h;
  *frame_len = total;
  return 1;
}

bool yp_ym_should_update_window(uint32_t consumed, uint32_t window) {
  if (consumed == 0) return false;
  return consumed >= window / 2;
}

// ---------------------------------------------------------------------------
// CONNECT line parsing
// ---------------------------------------------------------------------------
static bool host_char_ok(uint8_t ch) {
  if (ch >= 'a' && ch <= 'z') return true;
  if (ch >= 'A' && ch <= 'Z') return true;
  if (ch >= '0' && ch <= '9') return true;
  return ch == '.' || ch == '-' || ch == '_';
}

static bool host_valid(const uint8_t *h, size_t n) {
  size_t i;
  if (n == 0) return false;
  if (h[0] == '[') {  // bracketed IPv6 literal
    if (n < 3 || h[n - 1] != ']') return false;
    for (i = 1; i + 1 < n; i++) {
      uint8_t ch = h[i];
      bool ok = (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') ||
                (ch >= 'A' && ch <= 'F') || ch == ':' || ch == '.';
      if (!ok) return false;
    }
    return true;
  }
  for (i = 0; i < n; i++) {
    if (!host_char_ok(h[i])) return false;
  }
  return true;
}

int yp_parse_connect(const uint8_t *buf, size_t len, size_t max_line,
                     char *host, size_t host_cap, uint16_t *port,
                     size_t *line_len) {
  static const char prefix[] = "CONNECT tcp://";
  const size_t plen = sizeof(prefix) - 1;
  size_t i, eol = 0, colon = 0, host_len, port_len, value = 0;

  if (buf == NULL || host == NULL || port == NULL || line_len == NULL) {
    return -1;
  }
  if (len < plen) {
    return memcmp(buf, prefix, len) == 0 ? 0 : -1;
  }
  if (memcmp(buf, prefix, plen) != 0) return -1;
  if (len > max_line + 2) return -1;  // could never form a valid line

  for (i = plen; i < len; i++) {
    if (buf[i] == '\r') {
      if (i + 1 >= len) return 0;  // maybe the LF is still in flight
      if (buf[i + 1] != '\n') return -1;
      eol = i;
      break;
    }
    if (buf[i] == '\n') return -1;  // bare LF is not valid
  }
  if (eol == 0) return 0;  // need more bytes
  if (eol + 2 > max_line + 2) return -1;
  if (eol <= plen) return -1;

  // The port separator is the last ':' of the line; this also works for
  // bracketed IPv6 literals such as [::1]:80.
  for (i = eol; i > plen; i--) {
    if (buf[i - 1] == ':') {
      colon = i - 1;
      break;
    }
  }
  if (colon == 0) return -1;
  host_len = colon - plen;
  port_len = eol - colon - 1;
  if (!host_valid(buf + plen, host_len)) return -1;
  if (host_len >= host_cap) return -1;
  if (port_len == 0 || port_len > 5) return -1;
  for (i = 0; i < port_len; i++) {
    uint8_t ch = buf[colon + 1 + i];
    if (ch < '0' || ch > '9') return -1;
    value = value * 10 + (size_t) (ch - '0');
  }
  if (value == 0 || value > 65535) return -1;

  memcpy(host, buf + plen, host_len);
  host[host_len] = '\0';
  *port = (uint16_t) value;
  *line_len = eol + 2;
  return 1;
}

// ---------------------------------------------------------------------------
// Backoff
// ---------------------------------------------------------------------------
uint64_t yp_backoff_next(uint64_t cur, uint64_t min_ms, uint64_t max_ms) {
  uint64_t next;
  if (min_ms == 0) min_ms = 1;
  if (max_ms < min_ms) max_ms = min_ms;
  if (cur < min_ms) return min_ms;
  next = cur > max_ms / 2 ? max_ms : cur * 2;
  if (next > max_ms) next = max_ms;
  return next;
}

// ---------------------------------------------------------------------------
// Logging
// ---------------------------------------------------------------------------
void yp_logf(const yp_client *client, int level, const char *fmt, ...) {
  va_list ap;
  const char *tag;
  int cfg_level = client != NULL ? client->cfg.log_level : 1;
  if (level > cfg_level) return;
  switch (level) {
    case 0:
      tag = "ERROR";
      break;
    case 1:
      tag = "WARN";
      break;
    case 2:
      tag = "INFO";
      break;
    default:
      tag = "DEBUG";
      break;
  }
  fprintf(stderr, "[%" PRIu64 "][%s][yproxy] ", (uint64_t) mg_millis(), tag);
  va_start(ap, fmt);
  vfprintf(stderr, fmt, ap);
  va_end(ap);
  fputc('\n', stderr);
  fflush(stderr);
}
