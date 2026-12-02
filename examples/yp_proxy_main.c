// Example: connect to the tunnel server and forward every accepted stream to
// the TCP address announced in its CONNECT frame.
//
// Usage:
//   yp_proxy [ws_url]
//   YP_WS_URL=ws://host:port/path yp_proxy
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "yproxy.h"

static yp_client *g_client;

static void on_signal(int sig) {
  (void) sig;
  if (g_client != NULL) yp_stop(g_client);
}

static const char *event_name(yp_event_type t) {
  switch (t) {
    case YP_EV_CONNECTED:
      return "connected";
    case YP_EV_DISCONNECTED:
      return "disconnected";
    case YP_EV_STREAM_OPEN:
      return "stream_open";
    case YP_EV_STREAM_DATA:
      return "stream_data";
    case YP_EV_STREAM_CLOSE:
      return "stream_close";
    case YP_EV_ERROR:
      return "error";
    default:
      return "unknown";
  }
}

static void on_event(yp_client *client, const yp_event *ev, void *userdata) {
  (void) client;
  (void) userdata;
  switch (ev->type) {
    case YP_EV_CONNECTED:
      printf("[event] connected\n");
      break;
    case YP_EV_DISCONNECTED:
      printf("[event] disconnected\n");
      break;
    case YP_EV_STREAM_OPEN:
      printf("[event] stream %u -> %s\n", ev->stream_id,
             ev->target != NULL ? ev->target : "?");
      break;
    case YP_EV_STREAM_DATA:
      printf("[event] stream %u data %u bytes\n", ev->stream_id,
             (unsigned) ev->len);
      break;
    case YP_EV_STREAM_CLOSE:
      printf("[event] stream %u close code=%d (%s)\n", ev->stream_id, ev->code,
             ev->message != NULL ? ev->message : "");
      break;
    case YP_EV_ERROR:
      printf("[event] %s: %s\n", event_name(ev->type),
             ev->message != NULL ? ev->message : "");
      break;
    default:
      break;
  }
  fflush(stdout);
}

int main(int argc, char *argv[]) {
  yp_config cfg;
  int rc;

  yp_config_default(&cfg);
  cfg.ws_url = argc > 1 ? argv[1] : getenv("YP_WS_URL");
  if (cfg.ws_url == NULL || cfg.ws_url[0] == '\0') {
    cfg.ws_url = "ws://127.0.0.1:8080/tunnel";
  }
  cfg.ws_headers = getenv("YP_WS_HEADERS");  // e.g. "Authorization: Bearer x\r\n"
  cfg.log_level = getenv("YP_LOG_LEVEL") != NULL ? atoi(getenv("YP_LOG_LEVEL"))
                                                 : 2;

  printf("yproxy: ws=%s\n", cfg.ws_url);

  g_client = yp_create(&cfg, on_event, NULL);
  if (g_client == NULL) {
    fprintf(stderr, "yproxy: cannot create client (check ws_url)\n");
    return 1;
  }
  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);

  rc = yp_run(g_client);
  yp_destroy(g_client);
  g_client = NULL;
  return rc == 0 ? 0 : 1;
}
