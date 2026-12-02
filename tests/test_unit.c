// yproxy 库的单元测试。不需要外部服务器；
// 可选的实连测试仅在设置了 YP_LIVE_WS_URL 时运行。
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "yp_internal.h"
#include "yproxy.h"

static int g_failed;
static int g_checked;

#define CHECK(cond)                                                     \
  do {                                                                  \
    g_checked++;                                                        \
    if (!(cond)) {                                                      \
      printf("  FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);          \
      g_failed++;                                                       \
    }                                                                   \
  } while (0)

#define CHECK_EQ_INT(a, b)                                              \
  do {                                                                  \
    long long va = (long long) (a), vb = (long long) (b);               \
    g_checked++;                                                        \
    if (va != vb) {                                                     \
      printf("  FAIL %s:%d: %s (%lld) != %s (%lld)\n", __FILE__,        \
             __LINE__, #a, va, #b, vb);                                 \
      g_failed++;                                                       \
    }                                                                   \
  } while (0)

// ---------------------------------------------------------------------------
static void test_buffer(void) {
  struct yp_buf b;
  printf("test_buffer\n");
  memset(&b, 0, sizeof(b));
  CHECK(yp_buf_append(&b, "abc", 3));
  CHECK_EQ_INT(b.len, 3);
  CHECK(yp_buf_append(&b, "def", 3));
  yp_buf_consume(&b, 2);
  CHECK_EQ_INT(b.len, 4);
  CHECK(memcmp(b.buf, "cdef", 4) == 0);
  yp_buf_consume(&b, 100);
  CHECK_EQ_INT(b.len, 0);
  CHECK(yp_buf_append(&b, "", 0));
  yp_buf_free(&b);
  CHECK(b.buf == NULL);
}

// ---------------------------------------------------------------------------
static void test_yamux_codec(void) {
  uint8_t buf[64];
  struct yp_ym_hdr h;
  size_t frame_len = 0;
  uint8_t payload[8];

  printf("test_yamux_codec\n");
  yp_ym_encode(buf, YP_YM_DATA, YP_YM_SYN | YP_YM_ACK, 3, 100);
  CHECK(yp_ym_decode(buf, &h));
  CHECK_EQ_INT(h.version, YP_YM_VERSION);
  CHECK_EQ_INT(h.type, YP_YM_DATA);
  CHECK_EQ_INT(h.flags, YP_YM_SYN | YP_YM_ACK);
  CHECK_EQ_INT(h.stream_id, 3);
  CHECK_EQ_INT(h.length, 100);

  // 线格式为大端序；此处显式校验两个字段。
  CHECK_EQ_INT(buf[4], 0);
  CHECK_EQ_INT(buf[7], 3);

  buf[0] = 1;  // 不支持的版本
  CHECK(!yp_ym_decode(buf, &h));
  buf[0] = YP_YM_VERSION;
  buf[1] = 9;  // 未知类型
  CHECK(!yp_ym_decode(buf, &h));

  // 只有部分头部。
  yp_ym_encode(buf, YP_YM_DATA, 0, 1, 4);
  CHECK_EQ_INT(yp_ym_next_frame(buf, 5, 1024, &h, &frame_len), 0);
  // 只有头部，缺少负载。
  CHECK_EQ_INT(yp_ym_next_frame(buf, 12, 1024, &h, &frame_len), 0);
  // 完整帧。
  memset(payload, 0xaa, sizeof(payload));
  memcpy(buf + YP_YM_HDR_LEN, payload, 4);
  CHECK_EQ_INT(yp_ym_next_frame(buf, 16, 1024, &h, &frame_len), 1);
  CHECK_EQ_INT(frame_len, 16);
  CHECK_EQ_INT(h.length, 4);

  // 标量帧只需要头部。
  yp_ym_encode(buf, YP_YM_WINDOW_UPDATE, YP_YM_ACK, 7, 4096);
  CHECK_EQ_INT(yp_ym_next_frame(buf, 12, 1024, &h, &frame_len), 1);
  CHECK_EQ_INT(h.length, 4096);

  // 负载超限属于协议违规。
  yp_ym_encode(buf, YP_YM_DATA, 0, 1, 4096);
  CHECK_EQ_INT(yp_ym_next_frame(buf, 12, 1024, &h, &frame_len), -1);

  // 窗口补充遵循“窗口被消耗一半”的规则。
  CHECK(!yp_ym_should_update_window(0, 262144));
  CHECK(!yp_ym_should_update_window(1024, 262144));
  CHECK(yp_ym_should_update_window(131072, 262144));
  CHECK(yp_ym_should_update_window(2, 4));

  // 标量帧的头部取值必须完整保留：WINDOW_UPDATE 的增量就是流控信用，
  // 一旦被截断或清零，对端发送窗口永远补不回来。
  {
    uint8_t frame[32];
    size_t n = yp_ym_frame_build(frame, sizeof(frame), YP_YM_WINDOW_UPDATE, 0,
                                 7, NULL, 200000);
    CHECK_EQ_INT(n, YP_YM_HDR_LEN);
    CHECK(yp_ym_decode(frame, &h));
    CHECK_EQ_INT(h.type, YP_YM_WINDOW_UPDATE);
    CHECK_EQ_INT(h.stream_id, 7);
    CHECK_EQ_INT(h.length, 200000);

    n = yp_ym_frame_build(frame, sizeof(frame), YP_YM_PING, YP_YM_SYN, 0, NULL,
                          12345);
    CHECK_EQ_INT(n, YP_YM_HDR_LEN);
    CHECK(yp_ym_decode(frame, &h));
    CHECK_EQ_INT(h.flags, YP_YM_SYN);
    CHECK_EQ_INT(h.length, 12345);

    n = yp_ym_frame_build(frame, sizeof(frame), YP_YM_GOAWAY, 0, 0, NULL,
                          YP_GOAWAY_PROTO);
    CHECK_EQ_INT(n, YP_YM_HDR_LEN);
    CHECK(yp_ym_decode(frame, &h));
    CHECK_EQ_INT(h.length, YP_GOAWAY_PROTO);

    // 只有 DATA 帧复制负载。
    n = yp_ym_frame_build(frame, sizeof(frame), YP_YM_DATA, 0, 3, payload, 4);
    CHECK_EQ_INT(n, YP_YM_HDR_LEN + 4);
    CHECK(yp_ym_decode(frame, &h));
    CHECK_EQ_INT(h.length, 4);
    CHECK(memcmp(frame + YP_YM_HDR_LEN, payload, 4) == 0);

    // 缓冲区不足时必须拒绝构帧。
    CHECK_EQ_INT(yp_ym_frame_build(frame, YP_YM_HDR_LEN + 3, YP_YM_DATA, 0, 3,
                                   payload, 4),
                 0);
  }
}

// ---------------------------------------------------------------------------
static void test_connect_parser(void) {
  char host[128];
  uint16_t port = 0;
  size_t line_len = 0;
  const char *line = "CONNECT tcp://192.168.6.66:9780\r\n";
  char long_line[2100];

  printf("test_connect_parser\n");
  CHECK_EQ_INT(yp_parse_connect((const uint8_t *) line, strlen(line), 1024,
                                host, sizeof(host), &port, &line_len),
               1);
  CHECK(strcmp(host, "192.168.6.66") == 0);
  CHECK_EQ_INT(port, 9780);
  CHECK_EQ_INT(line_len, strlen(line));

  // 输入不完整时必须请求更多字节。
  CHECK_EQ_INT(yp_parse_connect((const uint8_t *) line, strlen(line) - 1, 1024,
                                host, sizeof(host), &port, &line_len),
               0);
  CHECK_EQ_INT(yp_parse_connect((const uint8_t *) "CONN", 4, 1024, host,
                                sizeof(host), &port, &line_len),
               0);
  // 零字节（head 缓冲尚未分配）表示“还没有任何字节”。
  CHECK_EQ_INT(yp_parse_connect(NULL, 0, 1024, host, sizeof(host), &port,
                                &line_len),
               0);

  // 错误的动词 / 协议方案。
  {
    const char *bad = "GET / HTTP/1.1\r\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) bad, strlen(bad), 1024,
                                  host, sizeof(host), &port, &line_len),
                 -1);
  }
  {
    const char *bad = "CONNECT udp://1.2.3.4:53\r\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) bad, strlen(bad), 1024,
                                  host, sizeof(host), &port, &line_len),
                 -1);
  }
  // 非法端口。
  {
    const char *cases[] = {"CONNECT tcp://h:0\r\n",    //
                           "CONNECT tcp://h:65536\r\n",  //
                           "CONNECT tcp://h:abc\r\n",    //
                           "CONNECT tcp://h:\r\n"};
    size_t i;
    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
      CHECK_EQ_INT(yp_parse_connect((const uint8_t *) cases[i],
                                    strlen(cases[i]), 1024, host,
                                    sizeof(host), &port, &line_len),
                   -1);
    }
  }
  // 空主机名 / 非法主机名。
  {
    const char *bad = "CONNECT tcp://:80\r\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) bad, strlen(bad), 1024,
                                  host, sizeof(host), &port, &line_len),
                 -1);
  }
  {
    const char *bad = "CONNECT tcp://a b:80\r\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) bad, strlen(bad), 1024,
                                  host, sizeof(host), &port, &line_len),
                 -1);
  }
  // 不接受单独的 LF。
  {
    const char *bad = "CONNECT tcp://1.2.3.4:80\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) bad, strlen(bad), 1024,
                                  host, sizeof(host), &port, &line_len),
                 -1);
  }
  // IPv6 字面量。
  {
    const char *ok = "CONNECT tcp://[::1]:8080\r\n";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) ok, strlen(ok), 1024,
                                  host, sizeof(host), &port, &line_len),
                 1);
    CHECK(strcmp(host, "[::1]") == 0);
    CHECK_EQ_INT(port, 8080);
  }
  // CRLF 之后的负载仅通过 line_len 体现。
  {
    const char *ok = "CONNECT tcp://1.2.3.4:80\r\nHELLO";
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) ok, strlen(ok), 1024,
                                  host, sizeof(host), &port, &line_len),
                 1);
    CHECK_EQ_INT(line_len, 26);
    CHECK(memcmp(ok + line_len, "HELLO", 5) == 0);
  }
  // 同一帧中行后的负载超过 max_connect_line 时，行本身仍然合法。
  {
    char big[2100];
    size_t n = (size_t) snprintf(big, sizeof(big), "%s", line);
    memset(big + n, 'x', sizeof(big) - n - 1);
    big[sizeof(big) - 1] = '\0';
    CHECK_EQ_INT(yp_parse_connect((const uint8_t *) big, strlen(big), 1024,
                                  host, sizeof(host), &port, &line_len),
                 1);
    CHECK_EQ_INT(line_len, strlen(line));
    CHECK(strcmp(host, "192.168.6.66") == 0);
  }
  // 超长行。
  memset(long_line, 'a', sizeof(long_line));
  memcpy(long_line, "CONNECT tcp://", 14);
  long_line[sizeof(long_line) - 3] = '\r';
  long_line[sizeof(long_line) - 2] = '\n';
  long_line[sizeof(long_line) - 1] = '\0';
  CHECK_EQ_INT(yp_parse_connect((const uint8_t *) long_line,
                                strlen(long_line), 1024, host, sizeof(host),
                                &port, &line_len),
               -1);
  // 主机名放不进输出缓冲区。
  CHECK_EQ_INT(yp_parse_connect((const uint8_t *) line, strlen(line), 1024,
                                host, 4, &port, &line_len),
               -1);
}

// ---------------------------------------------------------------------------
static void test_backoff(void) {
  printf("test_backoff\n");
  CHECK_EQ_INT(yp_backoff_next(0, 1000, 30000), 1000);
  CHECK_EQ_INT(yp_backoff_next(1000, 1000, 30000), 2000);
  CHECK_EQ_INT(yp_backoff_next(2000, 1000, 30000), 4000);
  CHECK_EQ_INT(yp_backoff_next(20000, 1000, 30000), 30000);
  CHECK_EQ_INT(yp_backoff_next(30000, 1000, 30000), 30000);
  CHECK_EQ_INT(yp_backoff_next(5, 1000, 500), 1000);
}

// ---------------------------------------------------------------------------
static void test_lifecycle_smoke(void) {
  yp_config cfg;
  yp_client *c;
  int i;

  printf("test_lifecycle_smoke\n");
  yp_config_default(&cfg);
  cfg.ws_url = "ws://127.0.0.1:1/tunnel";
  cfg.reconnect_max_ms = 0;  // 测试期间不进行重试循环
  c = yp_create(&cfg, NULL, NULL);
  CHECK(c != NULL);
  if (c == NULL) return;
  CHECK_EQ_INT(yp_stream_count(c), 0);
  CHECK(!yp_is_connected(c));
  CHECK(yp_start(c) == 0);
  for (i = 0; i < 5; i++) yp_poll(c, 10);
  CHECK(!yp_is_connected(c));
  yp_stop(c);
  for (i = 0; i < 3; i++) yp_poll(c, 0);
  yp_destroy(c);

  // 缺少 ws_url 时必须被拒绝。
  cfg.ws_url = NULL;
  CHECK(yp_create(&cfg, NULL, NULL) == NULL);
  cfg.ws_url = "";
  CHECK(yp_create(&cfg, NULL, NULL) == NULL);
}

// ---------------------------------------------------------------------------
// 针对已修复缺陷的回归用例（依赖 YP_TEST_HOOKS 直接驱动内部状态机）。
static void test_protocol_regressions(void) {
  yp_config cfg;
  yp_client *c;
  uint8_t frame[YP_YM_HDR_LEN];
  struct yp_stream *s;

  printf("test_protocol_regressions\n");
  yp_config_default(&cfg);
  cfg.ws_url = "ws://127.0.0.1:1/tunnel";
  cfg.reconnect_max_ms = 0;
  c = yp_create(&cfg, NULL, NULL);
  CHECK(c != NULL);
  if (c == NULL) return;

  // 1) 尚未拨号的流收到 FIN（带窗口增量）时必须安全销毁，而不是
  //    在释放后继续访问 send_window。
  s = yp_test_stream_new(c, 7);
  CHECK(s != NULL);
  yp_ym_encode(frame, YP_YM_WINDOW_UPDATE, YP_YM_FIN, 7, 1024);
  yp_test_feed(c, frame, sizeof(frame));
  CHECK_EQ_INT(yp_stream_count(c), 0);

  // 2) 会话失败后必须停止解析，后续帧不得再创建新流。
  s = yp_test_stream_new(c, 9);
  CHECK(s != NULL);
  yp_ym_encode(frame, YP_YM_DATA, YP_YM_SYN, 9, 0);
  yp_test_feed(c, frame, sizeof(frame));  // 重复 SYN -> 会话失败
  yp_ym_encode(frame, YP_YM_DATA, YP_YM_SYN, 11, 0);
  yp_test_feed(c, frame, sizeof(frame));
  CHECK_EQ_INT(yp_stream_count(c), 1);  // 仅剩流 9
  yp_destroy(c);

  // 3) 单条 WS 消息超过配置上限时判定会话失败并记录错误。
  yp_config_default(&cfg);
  cfg.ws_url = "ws://127.0.0.1:1/tunnel";
  cfg.reconnect_max_ms = 0;
  cfg.max_ws_message = 16;
  c = yp_create(&cfg, NULL, NULL);
  CHECK(c != NULL);
  if (c != NULL) {
    uint8_t big[32];
    memset(big, 0, sizeof(big));
    yp_test_feed(c, big, sizeof(big));
    CHECK(strstr(yp_last_error(c), "limit") != NULL);
    yp_destroy(c);
  }
}

// ---------------------------------------------------------------------------
static void test_stop_before_run(void) {
  yp_config cfg;
  yp_client *c;

  printf("test_stop_before_run\n");
  yp_config_default(&cfg);
  cfg.ws_url = "ws://127.0.0.1:1/tunnel";
  cfg.reconnect_max_ms = 0;
  c = yp_create(&cfg, NULL, NULL);
  CHECK(c != NULL);
  if (c == NULL) return;
  yp_stop(c);  // 在启动前取消
  CHECK_EQ_INT(yp_run(c), 0);
  CHECK(!yp_is_connected(c));
  CHECK_EQ_INT(yp_stream_count(c), 0);
  yp_destroy(c);
}

// ---------------------------------------------------------------------------
// 可选的、针对真实服务器的端到端检查。
static int g_live_connected;

static void live_on_event(yp_client *client, const yp_event *ev, void *ud) {
  (void) client;
  (void) ud;
  if (ev->type == YP_EV_CONNECTED) {
    g_live_connected = 1;
    printf("  [live] connected\n");
  } else if (ev->type == YP_EV_STREAM_OPEN) {
    printf("  [live] stream %u -> %s\n", ev->stream_id,
           ev->target != NULL ? ev->target : "?");
  } else if (ev->type == YP_EV_ERROR) {
    printf("  [live] error: %s\n", ev->message != NULL ? ev->message : "");
  }
}

static void test_live(void) {
  const char *url = getenv("YP_LIVE_WS_URL");
  yp_config cfg;
  yp_client *c;
  uint64_t deadline;
  int i;

  printf("test_live\n");
  if (url == NULL || url[0] == '\0') {
    printf("  SKIP: set YP_LIVE_WS_URL to run the end-to-end test\n");
    return;
  }
  yp_config_default(&cfg);
  cfg.ws_url = url;
  cfg.ws_headers = getenv("YP_LIVE_WS_HEADERS");
  cfg.log_level = 3;
  c = yp_create(&cfg, live_on_event, NULL);
  CHECK(c != NULL);
  if (c == NULL) return;
  CHECK(yp_start(c) == 0);
  deadline = mg_millis() + 5000;
  for (i = 0; i < 100 && mg_millis() < deadline && !g_live_connected; i++) {
    yp_poll(c, 50);
  }
  CHECK(g_live_connected == 1);
  for (i = 0; i < 20; i++) yp_poll(c, 50);
  yp_stop(c);
  for (i = 0; i < 3; i++) yp_poll(c, 10);
  yp_destroy(c);
}

int main(void) {
  printf("yproxy unit tests\n");
  test_buffer();
  test_yamux_codec();
  test_connect_parser();
  test_backoff();
  test_lifecycle_smoke();
  test_protocol_regressions();
  test_stop_before_run();
  test_live();
  printf("\n%d checks, %d failure(s)\n", g_checked, g_failed);
  return g_failed == 0 ? 0 : 1;
}
