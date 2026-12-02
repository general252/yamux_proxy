// yproxy - WebSocket + Yamux tunneling client library built on cesanta/mongoose.
//
// The library connects to a WebSocket endpoint, runs a Yamux session on top of
// it in "passive" mode (the remote peer opens streams), validates the first
// frame of every accepted stream ("CONNECT tcp://host:port\r\n"), dials the target
// TCP address and then relays bytes in both directions until one side closes.
#ifndef YPROXY_H
#define YPROXY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct yp_client yp_client;

// Events delivered to the user callback.
typedef enum {
  YP_EV_CONNECTED = 0,    // WebSocket handshake done, Yamux session usable
  YP_EV_DISCONNECTED,     // WebSocket closed; all streams were torn down
  YP_EV_STREAM_OPEN,      // Stream accepted and target TCP connected
  YP_EV_STREAM_DATA,      // Payload received from the target TCP socket
  YP_EV_STREAM_CLOSE,     // Stream finished, .code tells why
  YP_EV_ERROR             // Non fatal or fatal error, .message has details
} yp_event_type;

// Reason codes reported in yp_event.code for YP_EV_STREAM_CLOSE.
enum {
  YP_CLOSE_NORMAL = 0,          // peer sent FIN
  YP_CLOSE_TCP_CLOSED,          // target TCP socket closed first
  YP_CLOSE_REMOTE_RST,          // peer reset the stream
  YP_CLOSE_BAD_CONNECT,         // first frame is not a valid CONNECT line
  YP_CLOSE_CONNECT_TIMEOUT,     // no valid CONNECT line in time
  YP_CLOSE_TCP_CONNECT_FAILED,  // dialing the target failed
  YP_CLOSE_SESSION_LOST,        // WebSocket/Yamux session went away
  YP_CLOSE_OVERFLOW,            // flow-control buffer limit exceeded
  YP_CLOSE_LOCAL_SHUTDOWN,      // yp_stop()/yp_destroy() tore the stream down
  YP_CLOSE_PROTOCOL_ERROR       // Yamux protocol violation
};

typedef struct yp_event {
  yp_event_type type;
  uint32_t stream_id;  // 0 when not scoped to a stream
  const char *target;  // YP_EV_STREAM_OPEN: "host:port" text, NULL otherwise
  const uint8_t *data; // YP_EV_STREAM_DATA: payload, valid only during callback
  size_t len;
  int code;            // YP_CLOSE_* for STREAM_CLOSE, 0 otherwise
  const char *message; // Human readable detail for ERROR/CLOSE, may be NULL
} yp_event;

typedef void (*yp_event_fn)(yp_client *client, const yp_event *ev,
                            void *userdata);

typedef struct yp_stats {
  uint64_t ws_bytes_in;    // bytes received from the WebSocket
  uint64_t ws_bytes_out;   // bytes sent to the WebSocket
  uint64_t tcp_bytes_in;   // bytes read from target sockets
  uint64_t tcp_bytes_out;  // bytes written to target sockets
  uint64_t streams_opened;
  uint64_t streams_closed;
  uint64_t reconnects;
  uint64_t connect_errors;
  uint32_t rtt_ms;  // last Yamux PING round-trip time
} yp_stats;

typedef struct yp_config {
  // ws://host:port/path or wss://host:port/path. Required.
  const char *ws_url;
  // Extra HTTP headers appended to the upgrade request. Each must end with
  // "\r\n" (for example "Authorization: Bearer x\r\n"). Optional.
  const char *ws_headers;
  // TLS (only meaningful when built with -DMG_TLS != MG_TLS_NONE).
  const char *tls_ca_pem;       // PEM bundle; NULL means none supplied
  bool tls_skip_verify;         // disable certificate/hostname checks
  // Keepalive / liveness. 0 disables the corresponding timer.
  uint32_t ws_ping_interval_ms;     // default 15000
  uint32_t yamux_ping_interval_ms;  // default 20000
  uint32_t idle_timeout_ms;         // default 60000 (no inbound frame at all)
  // Reconnect policy. reconnect_max_ms == 0 disables automatic reconnects.
  uint32_t reconnect_min_ms;  // default 1000
  uint32_t reconnect_max_ms;  // default 30000
  uint32_t reconnect_jitter_ms;  // default 250
  // Timeouts and limits.
  uint32_t stream_open_timeout_ms;  // CONNECT line must arrive in time, 10000
  uint32_t tcp_connect_timeout_ms;  // target dial timeout, 10000
  size_t max_connect_line;          // default 1024
  size_t max_frame_payload;         // default 1 MiB
  size_t max_stream_buffer;         // default 4 MiB (per direction)
  uint32_t stream_window;           // receive window, default 256 KiB
  int max_streams;                  // concurrent streams, default 256
  int log_level;                    // 0=error 1=warn 2=info 3=debug, default 1
} yp_config;

// Fills cfg with the defaults documented above (ws_url stays NULL).
void yp_config_default(yp_config *cfg);

// Creates a client. Strings in cfg are copied, so the caller may release them.
// Returns NULL on allocation failure or when cfg->ws_url is missing.
yp_client *yp_create(const yp_config *cfg, yp_event_fn fn, void *userdata);

// Stops everything (close streams, close WebSocket, free the manager).
// Must not be called from within an event callback; call yp_stop() there.
void yp_destroy(yp_client *client);

// Starts the client and requests an immediate connection. Non blocking.
// Returns 0 on success, -1 when networking cannot be initialised.
int yp_start(yp_client *client);

// Runs one event-loop iteration, waiting at most wait_ms for I/O (internally
// capped so heartbeats and reconnects stay accurate). 0 is a good value for
// embedding into an existing loop.
void yp_poll(yp_client *client, int wait_ms);

// Blocking convenience wrapper: polls until yp_stop() is called or a fatal
// error occurs. Returns 0 on a clean stop.
int yp_run(yp_client *client);

// Requests shutdown. Safe to call from a signal handler or another thread.
void yp_stop(yp_client *client);

bool yp_is_connected(const yp_client *client);
int yp_stream_count(const yp_client *client);
// Last error message, or an empty string. Valid until the next poll.
const char *yp_last_error(const yp_client *client);
void yp_get_stats(const yp_client *client, yp_stats *out);

#ifdef __cplusplus
}
#endif

#endif  // YPROXY_H
