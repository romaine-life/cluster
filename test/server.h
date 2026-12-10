// The tests' HTTP server (the Rust tests' scripted Server), on ix/serve: it runs the test's handler
// for each request with the hit's number, which answers, or streams lines and holds the connection
// open until the client leaves. Trimmed from ix/netclient's test/server.h, as ix/shows-control's
// is, then moved onto ix/serve (ORD-557), which closes a connection after its answer where the
// server before kept it for the next request. Every server is stopped by its test, which joins its
// threads and frees what it held, so the test build's leak list stays empty.
#ifndef CLUSTER_TEST_SERVER_H
#define CLUSTER_TEST_SERVER_H

#include "base.h"
#include "platform/thread.h"
#include "serve.h"

#include <stdio.h>

// A request as the server read it.
struct seen {
    struct buf method, target, body, authorization;
};

// The connection a handler answers on.
struct conn {
    struct serve_request *req;
};

typedef void server_handler(void *ctx, size_t hit, const struct seen *req, struct conn *c);

struct server {
    struct serve_server serve;
    char addr[64]; // 127.0.0.1:<port>
    server_handler *handler;
    void *ctx;
    struct platform_mutex lock;
    size_t hits;
};

// An answer: the status line's ("404 Not Found"), a Content-Length, and the body.
static void server_answer(struct conn *c, const char *status, str body) {
    uint16_t code = 0;
    for (const char *p = status; *p >= '0' && *p <= '9'; p++) {
        code = (uint16_t)(code * 10 + (*p - '0'));
    }
    serve_reply(c->req, code, STR(""), body, nullptr, 0);
}

// A stream: a chunked 200, each line a chunk with its line feed, then the connection held open
// until the client leaves or the server stops.
static void server_stream(struct conn *c, const str *lines, size_t count) {
    struct serve_field chunked = {STR("Transfer-Encoding"), STR("chunked")};
    struct error err;
    if (serve_stream_begin(c->req, 200, STR(""), &chunked, 1, &err) != status_ok) {
        return;
    }
    struct buf chunk;
    buf_init(&chunk, alloc_heap());
    for (size_t i = 0; i < count; i++) {
        buf_clear(&chunk);
        buf_format(&chunk, "%zx\r\n%.*s\n\r\n", lines[i].len + 1, (int)lines[i].len, lines[i].ptr);
        (void)serve_stream_write(c->req, buf_str(&chunk), &err);
    }
    buf_drop(&chunk);
    serve_hold(c->req);
}

static void server_keep(struct buf *b, str s) {
    buf_init(b, alloc_heap());
    buf_put(b, s);
}

static void server_serve(void *ctx, struct serve_request *r) {
    struct server *srv = ctx;
    struct seen req;
    server_keep(&req.method, r->method);
    server_keep(&req.target, r->target);
    server_keep(&req.body, r->body);
    str authorization = STR("");
    (void)serve_header(r, STR("Authorization"), &authorization);
    server_keep(&req.authorization, authorization);
    platform_mutex_lock(&srv->lock);
    size_t hit = ++srv->hits;
    platform_mutex_unlock(&srv->lock);
    struct conn c = {.req = r};
    srv->handler(srv->ctx, hit, &req, &c);
    buf_drop(&req.method);
    buf_drop(&req.target);
    buf_drop(&req.body);
    buf_drop(&req.authorization);
}

static struct server *server_start(server_handler *handler, void *ctx) {
    struct server *srv = ALLOC_ZEROED(alloc_heap(), struct server, 1);
    srv->handler = handler;
    srv->ctx = ctx;
    platform_mutex_init(&srv->lock);
    struct serve_options o = {.thread = "test-conn"};
    struct error err;
    if (serve_start(&srv->serve, &o, server_serve, srv, &err) != status_ok) {
        fault("test server: %s", err.text);
    }
    (void)snprintf(srv->addr, sizeof srv->addr, "127.0.0.1:%u", (unsigned)srv->serve.port);
    return srv;
}

// Stops it: no more connections, every connection shut, every thread joined, everything freed.
static void server_stop(struct server *srv) {
    serve_stop(&srv->serve);
    platform_mutex_finish(&srv->lock);
    ALLOC_DROP(alloc_heap(), srv, 1);
}

#endif
