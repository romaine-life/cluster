// house: os
// The tests' HTTP server (the Rust tests' scripted Server): it reads each request on a connection
// and runs the test's handler with the hit's number, which answers, or streams lines and holds the
// connection open until the client leaves. It listens on 127.0.0.1 with the OS's sockets, so this
// file is an OS file. Trimmed from ix/netclient's test/server.h, as ix/shows-control's is. Every
// server is stopped by its test, which joins its threads and frees what it held, so the test
// build's leak list stays empty.
#ifndef CLUSTER_TEST_SERVER_H
#define CLUSTER_TEST_SERVER_H

#include "base.h"
#include "platform/thread.h"

#include <stdio.h>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET server_socket;
typedef int server_count; // what send and recv return
#define SERVER_NO_SOCKET INVALID_SOCKET
#define server_close closesocket
#define SERVER_SHUT_BOTH SD_BOTH
#else
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
typedef int server_socket;
typedef ssize_t server_count; // what send and recv return
#define SERVER_NO_SOCKET (-1)
#define server_close close
#define SERVER_SHUT_BOTH SHUT_RDWR
#endif

#define SERVER_GROW(ptr, old_count, new_count)                                                                     \
    ((ptr) == nullptr ? ALLOC(alloc_heap(), typeof(*(ptr)), (new_count))                                           \
                      : ALLOC_RESIZE(alloc_heap(), (ptr), (old_count), (new_count)))

// A request as the server read it.
struct seen {
    struct buf method, target, body, authorization;
};

struct conn;
typedef void server_handler(void *ctx, size_t hit, const struct seen *req, struct conn *c);

struct server {
    server_socket listener;
    char addr[64]; // 127.0.0.1:<port>
    server_handler *handler;
    void *ctx;
    struct platform_mutex lock;
    size_t hits;
    struct seen *seen;
    size_t seen_count, seen_cap;
    struct conn **live;
    size_t live_count, live_cap;
    struct platform_thread *acceptor;
    bool stopping;
};

struct conn {
    struct server *server;
    server_socket s;
    struct platform_thread *thread;
    char in[8192];
    size_t in_at, in_len;
};

static void server_send(struct conn *c, str bytes) {
    size_t at = 0;
    while (at < bytes.len) {
        server_count n = send(c->s, &bytes.ptr[at], (int)(bytes.len - at), 0);
        if (n <= 0) {
            return;
        }
        at += (size_t)n;
    }
}

// An answer: the status line, a Content-Length, and the body.
static void server_answer(struct conn *c, const char *status, str body) {
    struct buf out;
    buf_init(&out, alloc_heap());
    buf_format(&out, "HTTP/1.1 %s\r\nContent-Length: %zu\r\n\r\n", status, body.len);
    buf_put(&out, body);
    server_send(c, buf_str(&out));
    buf_drop(&out);
}

static bool server_stopping(struct server *srv) {
    platform_mutex_lock(&srv->lock);
    bool stopping = srv->stopping;
    platform_mutex_unlock(&srv->lock);
    return stopping;
}

// One byte of the connection, or -1 at its end or once the server stops: it looks every 50 ms,
// since a shutdown doesn't wake a blocked recv on Windows while the client keeps its end open.
static int conn_byte(struct conn *c) {
    if (c->in_at == c->in_len) {
        for (;;) {
            fd_set readable;
            FD_ZERO(&readable);
            FD_SET(c->s, &readable);
            struct timeval wait = {.tv_sec = 0, .tv_usec = 50'000};
            int ready = select((int)c->s + 1, &readable, nullptr, nullptr, &wait);
            if (ready > 0) {
                break;
            }
            if (ready < 0 || server_stopping(c->server)) {
                return -1;
            }
        }
        server_count n = recv(c->s, c->in, (int)sizeof c->in, 0);
        if (n <= 0) {
            return -1;
        }
        c->in_at = 0;
        c->in_len = (size_t)n;
    }
    return (unsigned char)c->in[c->in_at++];
}

// A line without its CR LF; false at the connection's end.
static bool conn_line(struct conn *c, struct buf *line) {
    buf_clear(line);
    for (;;) {
        int b = conn_byte(c);
        if (b < 0) {
            return false;
        }
        if (b == '\n') {
            if (line->len > 0 && line->ptr[line->len - 1] == '\r') {
                line->len--;
            }
            return true;
        }
        buf_put_byte(line, (char)b);
    }
}

// A stream: a chunked 200, each line a chunk with its line feed, then the connection held open
// until the client leaves or the server stops.
static void server_stream(struct conn *c, const str *lines, size_t count) {
    server_send(c, STR("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"));
    struct buf chunk;
    buf_init(&chunk, alloc_heap());
    for (size_t i = 0; i < count; i++) {
        buf_clear(&chunk);
        buf_format(&chunk, "%zx\r\n%.*s\n\r\n", lines[i].len + 1, (int)lines[i].len, lines[i].ptr);
        server_send(c, buf_str(&chunk));
    }
    buf_drop(&chunk);
    while (conn_byte(c) >= 0) {
    }
}

static str server_trim(str s) {
    while (s.len > 0 && (s.ptr[0] == ' ' || s.ptr[0] == '\t')) {
        s = str_slice(s, 1, s.len - 1);
    }
    while (s.len > 0 && (s.ptr[s.len - 1] == ' ' || s.ptr[s.len - 1] == '\t')) {
        s.len--;
    }
    return s;
}

static bool server_same_name(str a, str b) {
    if (a.len != b.len) {
        return false;
    }
    for (size_t i = 0; i < a.len; i++) {
        char x = a.ptr[i], y = b.ptr[i];
        if ((x >= 'A' && x <= 'Z' ? x + 32 : x) != (y >= 'A' && y <= 'Z' ? y + 32 : y)) {
            return false;
        }
    }
    return true;
}

static void seen_drop(struct seen *req) {
    buf_drop(&req->method);
    buf_drop(&req->target);
    buf_drop(&req->body);
    buf_drop(&req->authorization);
}

static void conn_serve(void *arg) {
    struct conn *c = arg;
    struct server *srv = c->server;
    struct buf line;
    buf_init(&line, alloc_heap());
    while (conn_line(c, &line)) {
        struct seen req;
        buf_init(&req.method, alloc_heap());
        buf_init(&req.target, alloc_heap());
        buf_init(&req.body, alloc_heap());
        buf_init(&req.authorization, alloc_heap());
        str l = buf_str(&line);
        size_t sp = str_find(l, STR(" "));
        buf_put(&req.method, str_slice(l, 0, sp));
        str rest = sp < l.len ? str_slice(l, sp + 1, l.len - sp - 1) : STR("");
        buf_put(&req.target, str_slice(rest, 0, str_find(rest, STR(" "))));
        size_t length = 0;
        bool ok = conn_line(c, &line);
        while (ok && line.len > 0) {
            str h = buf_str(&line);
            size_t colon = str_find(h, STR(":"));
            str name = server_trim(str_slice(h, 0, colon));
            str value = colon < h.len ? server_trim(str_slice(h, colon + 1, h.len - colon - 1)) : STR("");
            if (server_same_name(name, STR("Authorization"))) {
                buf_put(&req.authorization, value);
            }
            if (server_same_name(name, STR("Content-Length"))) {
                length = 0;
                for (size_t k = 0; k < value.len && value.ptr[k] >= '0' && value.ptr[k] <= '9'; k++) {
                    length = length * 10 + (size_t)(value.ptr[k] - '0');
                }
            }
            ok = conn_line(c, &line);
        }
        for (size_t i = 0; ok && i < length; i++) {
            int b = conn_byte(c);
            ok = b >= 0;
            if (ok) {
                buf_put_byte(&req.body, (char)b);
            }
        }
        if (!ok) {
            seen_drop(&req);
            break;
        }
        platform_mutex_lock(&srv->lock);
        size_t hit = ++srv->hits;
        if (srv->seen_count == srv->seen_cap) {
            size_t cap = srv->seen_cap == 0 ? 8 : srv->seen_cap * 2;
            srv->seen = SERVER_GROW(srv->seen, srv->seen_cap, cap);
            srv->seen_cap = cap;
        }
        srv->seen[srv->seen_count++] = req;
        platform_mutex_unlock(&srv->lock);
        srv->handler(srv->ctx, hit, &req, c);
    }
    buf_drop(&line);
}

static void server_accept(void *arg) {
    struct server *srv = arg;
    for (;;) {
        server_socket s = accept(srv->listener, nullptr, nullptr);
        if (s == SERVER_NO_SOCKET) {
            return;
        }
        platform_mutex_lock(&srv->lock);
        if (srv->stopping) {
            platform_mutex_unlock(&srv->lock);
            server_close(s);
            return;
        }
        struct conn *c = ALLOC_ZEROED(alloc_heap(), struct conn, 1);
        c->server = srv;
        c->s = s;
        if (srv->live_count == srv->live_cap) {
            size_t cap = srv->live_cap == 0 ? 8 : srv->live_cap * 2;
            srv->live = SERVER_GROW(srv->live, srv->live_cap, cap);
            srv->live_cap = cap;
        }
        srv->live[srv->live_count++] = c;
        struct error err;
        if (platform_thread_start(conn_serve, c, 0, "test-conn", &c->thread, &err) != status_ok) {
            fault("test server: %s", err.text);
        }
        platform_mutex_unlock(&srv->lock);
    }
}

static struct server *server_start(server_handler *handler, void *ctx) {
#ifdef _WIN32
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        fault("WSAStartup failed");
    }
#endif
    struct server *srv = ALLOC_ZEROED(alloc_heap(), struct server, 1);
    srv->handler = handler;
    srv->ctx = ctx;
    platform_mutex_init(&srv->lock);
    srv->listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    struct sockaddr_in at = {.sin_family = AF_INET, .sin_port = 0};
    at.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    socklen_t size = sizeof at;
    if (srv->listener == SERVER_NO_SOCKET || bind(srv->listener, (struct sockaddr *)&at, sizeof at) != 0 ||
        listen(srv->listener, 64) != 0 || getsockname(srv->listener, (struct sockaddr *)&at, &size) != 0) {
        fault("test server: can't listen on 127.0.0.1");
    }
    snprintf(srv->addr, sizeof srv->addr, "127.0.0.1:%u", (unsigned)ntohs(at.sin_port));
    struct error err;
    if (platform_thread_start(server_accept, srv, 0, "test-accept", &srv->acceptor, &err) != status_ok) {
        fault("test server: %s", err.text);
    }
    return srv;
}

// Stops it: no more connections, every connection shut, every thread joined, everything freed.
static void server_stop(struct server *srv) {
    platform_mutex_lock(&srv->lock);
    srv->stopping = true;
    platform_mutex_unlock(&srv->lock);
    shutdown(srv->listener, SERVER_SHUT_BOTH);
    server_close(srv->listener);
    platform_thread_join(srv->acceptor);
    for (size_t i = 0; i < srv->live_count; i++) {
        shutdown(srv->live[i]->s, SERVER_SHUT_BOTH);
    }
    for (size_t i = 0; i < srv->live_count; i++) {
        platform_thread_join(srv->live[i]->thread);
        server_close(srv->live[i]->s);
        ALLOC_DROP(alloc_heap(), srv->live[i], 1);
    }
    for (size_t i = 0; i < srv->seen_count; i++) {
        seen_drop(&srv->seen[i]);
    }
    if (srv->seen != nullptr) {
        ALLOC_DROP(alloc_heap(), srv->seen, srv->seen_cap);
    }
    if (srv->live != nullptr) {
        ALLOC_DROP(alloc_heap(), srv->live, srv->live_cap);
    }
    platform_mutex_finish(&srv->lock);
    ALLOC_DROP(alloc_heap(), srv, 1);
#ifdef _WIN32
    WSACleanup();
#endif
}

#endif
