// The Rust's tests (rust/src/tests.rs, Go's watch_test.go and argo_test.go carried over, and
// scan.rs's) against a stand-in cluster API and Argo CD on a local port (server.h).
#include "cluster.h"

#include <test_harness.h>
#include <stdio.h>
#include <string.h>

#include "../src/internal.h"
#include "platform/core.h"
#include "platform/text.h"
#include "server.h"

// ---- Apps as the API sends them

static void item(struct buf *out, const char *name, const char *revision, const char *health, const char *version) {
    buf_format(out,
               "{\"metadata\":{\"name\":\"%s\",\"resourceVersion\":\"%s\"},\"spec\":{\"source\":{\"repoURL\":"
               "\"https://forgejo.romaine.life/o/%s.git\"}},\"status\":{\"sync\":{\"status\":\"Synced\","
               "\"revision\":\"%s\"},\"health\":{\"status\":\"%s\"},\"reconciledAt\":\"%s\",\"summary\":{"
               "\"images\":[\"forgejo.romaine.life/o/%s:v1.0.0\"]}}}",
               name, version, name, revision, health, version, name);
}

static void argo_item(struct buf *out, const char *name, const char *revision, const char *health,
                      const char *version) {
    buf_format(out,
               "{\"metadata\":{\"name\":\"%s\",\"resourceVersion\":\"%s\"},\"spec\":{\"source\":{\"repoURL\":"
               "\"https://github.com/o/%s.git\"}},\"status\":{\"sync\":{\"status\":\"Synced\",\"revision\":\"%s\"},"
               "\"health\":{\"status\":\"%s\"},\"summary\":{\"images\":[\"romainecr.azurecr.io/%s:v0.1.67@sha256:"
               "ab\"]}}}",
               name, version, name, revision, health, name);
}

// A request's target as path and query.
static void split_target(const struct seen *req, str *path, str *query) {
    str target = buf_str(&req->target);
    size_t q = str_find(target, STR("?"));
    *path = str_slice(target, 0, q);
    *query = q < target.len ? str_slice(target, q + 1, target.len - q - 1) : STR("");
}

static bool has_param(str query, str param) {
    while (query.len > 0) {
        size_t amp = str_find(query, STR("&"));
        if (str_eq(str_slice(query, 0, amp), param)) {
            return true;
        }
        query = amp < query.len ? str_slice(query, amp + 1, query.len - amp - 1) : STR("");
    }
    return false;
}

// ---- What the watch reported, with a wait for it to say enough

struct noted {
    struct platform_mutex lock;
    struct platform_cond cv;
    size_t listed;
    struct platform_buf_list changed; // "name health"
};

static void noted_init(struct noted *n) {
    *n = (struct noted){0};
    platform_mutex_init(&n->lock);
    platform_cond_init(&n->cv);
    platform_buf_list_init(&n->changed, alloc_heap());
}

static void noted_drop(struct noted *n) {
    platform_buf_list_drop(&n->changed);
    platform_cond_finish(&n->cv);
    platform_mutex_finish(&n->lock);
}

// Waits up to 5 seconds for at least listed lists and changed changes.
static bool noted_until(struct noted *n, size_t listed, size_t changed) {
    uint64_t deadline = platform_timer_ms() + 5000;
    platform_mutex_lock(&n->lock);
    while (n->listed < listed || n->changed.len < changed) {
        uint64_t now = platform_timer_ms();
        if (now >= deadline) {
            break;
        }
        (void)platform_cond_wait_ms(&n->cv, &n->lock, deadline - now);
    }
    bool ok = n->listed >= listed && n->changed.len >= changed;
    if (!ok) {
        (void)fprintf(stderr, "listed %zu, changed %zu\n", n->listed, n->changed.len);
    }
    platform_mutex_unlock(&n->lock);
    return ok;
}

// The hooks a test's watch calls: a fixed token, whether it is wanted, and what it noted.
struct hooks {
    const char *token;
    struct platform_mutex lock;
    bool wanted;
    struct noted noted;
};

STATUS static enum status hook_token(void *ctx, struct netclient_cancel *cancel, struct buf *token,
                                     struct error *err) {
    (void)cancel;
    (void)err;
    struct hooks *h = ctx;
    buf_put(token, str_from(h->token));
    return status_ok;
}

static bool hook_wanted(void *ctx) {
    struct hooks *h = ctx;
    platform_mutex_lock(&h->lock);
    bool wanted = h->wanted;
    platform_mutex_unlock(&h->lock);
    return wanted;
}

static void hook_listed(void *ctx) {
    struct hooks *h = ctx;
    platform_mutex_lock(&h->noted.lock);
    h->noted.listed++;
    platform_cond_broadcast(&h->noted.cv);
    platform_mutex_unlock(&h->noted.lock);
}

static void hook_changed(void *ctx, const struct cluster_app *a) {
    struct hooks *h = ctx;
    struct buf line;
    buf_init(&line, alloc_heap());
    buf_format(&line, "%.*s %.*s", (int)a->name.len, a->name.ptr, (int)a->health.len, a->health.ptr);
    platform_mutex_lock(&h->noted.lock);
    platform_buf_list_push(&h->noted.changed, buf_str(&line));
    platform_cond_broadcast(&h->noted.cv);
    platform_mutex_unlock(&h->noted.lock);
    buf_drop(&line);
}

static void hooks_init(struct hooks *h, const char *token, bool wanted) {
    *h = (struct hooks){.token = token, .wanted = wanted};
    platform_mutex_init(&h->lock);
    noted_init(&h->noted);
}

static void hooks_set_wanted(struct hooks *h, bool wanted) {
    platform_mutex_lock(&h->lock);
    h->wanted = wanted;
    platform_mutex_unlock(&h->lock);
}

static void hooks_drop(struct hooks *h) {
    noted_drop(&h->noted);
    platform_mutex_finish(&h->lock);
}

static struct cluster_hooks hooks_of(struct hooks *h) {
    return (struct cluster_hooks){
        .token = hook_token,
        .wanted = hook_wanted,
        .listed = hook_listed,
        .changed = hook_changed,
        .ctx = h,
    };
}

// ---- The cluster's API: each list answers with the apps, and each watch plays the next script of
// events, then stays open until the client leaves.

struct api {
    struct server *srv;
    struct platform_mutex lock;
    size_t lists;
    const char *auth;
    struct buf list; // the list's answer
    const str *const *scripts;
    const size_t *script_lens;
    size_t script_count, next_script;
};

static void api_answer(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)hit;
    struct api *x = ctx;
    str path, query;
    split_target(req, &path, &query);
    if (!str_eq(path, STR("/apis/argoproj.io/v1alpha1/namespaces/argocd/applications"))) {
        server_answer(c, "404 Not Found", STR("404 page not found\n"));
        return;
    }
    platform_mutex_lock(&x->lock);
    bool signed_in = str_eq(buf_str(&req->authorization), str_from(x->auth));
    platform_mutex_unlock(&x->lock);
    if (!signed_in) {
        server_answer(c, "401 Unauthorized", STR("{\"reason\":\"Unauthorized\"}\n"));
        return;
    }
    if (!has_param(query, STR("watch=1"))) {
        platform_mutex_lock(&x->lock);
        x->lists++;
        platform_mutex_unlock(&x->lock);
        server_answer(c, "200 OK", buf_str(&x->list));
        return;
    }
    platform_mutex_lock(&x->lock);
    size_t n = x->next_script < x->script_count ? x->next_script++ : x->script_count;
    platform_mutex_unlock(&x->lock);
    if (n < x->script_count) {
        server_stream(c, x->scripts[n], x->script_lens[n]);
    } else {
        server_stream(c, nullptr, 0);
    }
}

// apps is the items' JSON, comma-separated.
static void api_start(struct api *x, str apps, const str *const *scripts, const size_t *script_lens,
                      size_t script_count) {
    *x = (struct api){.auth = "Bearer t1", .scripts = scripts, .script_lens = script_lens,
                      .script_count = script_count};
    platform_mutex_init(&x->lock);
    buf_init(&x->list, alloc_heap());
    buf_format(&x->list, "{\"metadata\":{\"resourceVersion\":\"10\"},\"items\":[%.*s]}", (int)apps.len, apps.ptr);
    x->srv = server_start(api_answer, x);
}

static size_t api_lists(struct api *x) {
    platform_mutex_lock(&x->lock);
    size_t n = x->lists;
    platform_mutex_unlock(&x->lock);
    return n;
}

static void api_stop(struct api *x) {
    server_stop(x->srv);
    buf_drop(&x->list);
    platform_mutex_finish(&x->lock);
}

// ---- A watch running on its own thread until the test ends

struct running {
    struct hooks h;
    struct cluster_watch w;
    struct netclient_cancel *run;
    struct platform_thread *thread;
};

static void running_main(void *arg) {
    struct running *r = arg;
    cluster_watch_run(&r->w, r->run);
}

static void running_start(struct running *r, const char *url, bool wanted, bool argo, const char *token) {
    hooks_init(&r->h, token, wanted);
    struct cluster_hooks hooks = hooks_of(&r->h);
    if (argo) {
        cluster_watch_init_argo(&r->w, &hooks);
    } else {
        cluster_watch_init(&r->w, &hooks);
    }
    buf_clear(&r->w.url);
    buf_format(&r->w.url, "http://%s", url);
    r->run = netclient_cancel_new();
    struct error err;
    if (platform_thread_start(running_main, r, 0, "test-watch", &r->thread, &err) != status_ok) {
        fault("test watch: %s", err.text);
    }
}

static void running_stop(struct running *r) {
    netclient_cancel_cancel(r->run);
    platform_thread_join(r->thread);
    netclient_cancel_unref(r->run);
    cluster_watch_drop(&r->w);
    hooks_drop(&r->h);
}

static bool changed_are_of(struct hooks *h, const char *const *want, size_t count) {
    platform_mutex_lock(&h->noted.lock);
    bool same = h->noted.changed.len == count;
    for (size_t i = 0; same && i < count; i++) {
        same = str_eq(buf_str(&h->noted.changed.items[i]), str_from(want[i]));
    }
    platform_mutex_unlock(&h->noted.lock);
    return same;
}

static bool changed_are(struct running *r, const char *const *want, size_t count) {
    return changed_are_of(&r->h, want, count);
}

TEST(nothing_is_read_until_something_wants_the_cluster) {
    struct buf apps;
    buf_init(&apps, alloc_heap());
    item(&apps, "web", "c1", "Healthy", "5");
    struct api api;
    api_start(&api, buf_str(&apps), nullptr, nullptr, 0);
    struct running *r = ALLOC_ZEROED(alloc_heap(), struct running, 1);
    running_start(r, api.srv->addr, false, false, "t1");
    cluster_watch_wake(&r->w);
    struct cluster_apps got = {0};
    enum cluster_unread why = cluster_unread_cant_read;
    struct error err;
    EXPECT_EQ(cluster_watch_apps(&r->w, &got, &why, &err), status_failed);
    EXPECT_EQ(why, cluster_unread_not);
    EXPECT_STR_EQ(error_text(&err), STR("strip-owner hasn't read the cluster's Argo CD apps yet"));
    EXPECT_EQ(api_lists(&api), 0U);
    hooks_set_wanted(&r->h, true);
    cluster_watch_wake(&r->w);
    CHECK(noted_until(&r->h.noted, 1, 0));
    CHECK_EQ(cluster_watch_apps(&r->w, &got, &why, &err), status_ok);
    CHECK_EQ(got.len, 1U);
    EXPECT_STR_EQ(buf_str(&got.items[0].name), STR("web"));
    EXPECT_STR_EQ(cluster_app_revision(&got.items[0], STR("o/web")), STR("c1"));
    EXPECT_STR_EQ(cluster_app_tag(&got.items[0], STR("forgejo.romaine.life/o/web")), STR("v1.0.0"));
    cluster_apps_drop(&got);
    running_stop(r);
    ALLOC_DROP(alloc_heap(), r, 1);
    api_stop(&api);
    buf_drop(&apps);
}

// Argo CD rewrites an app on every refresh; only a change a delivery reads is passed on.
TEST(only_a_change_a_delivery_reads_is_passed_on) {
    struct buf apps, e1, e3, e4;
    buf_init(&apps, alloc_heap());
    buf_init(&e1, alloc_heap());
    buf_init(&e3, alloc_heap());
    buf_init(&e4, alloc_heap());
    item(&apps, "web", "c1", "Healthy", "5");
    buf_put(&e1, STR("{\"type\":\"MODIFIED\",\"object\":"));
    item(&e1, "web", "c1", "Healthy", "6");
    buf_put(&e1, STR("}"));
    buf_put(&e3, STR("{\"type\":\"MODIFIED\",\"object\":"));
    item(&e3, "web", "c2", "Progressing", "8");
    buf_put(&e3, STR("}"));
    buf_put(&e4, STR("{\"type\":\"ADDED\",\"object\":"));
    item(&e4, "api", "c1", "Healthy", "9");
    buf_put(&e4, STR("}"));
    const str script[] = {
        buf_str(&e1),
        STR("{\"type\":\"BOOKMARK\",\"object\":{\"metadata\":{\"resourceVersion\":\"7\"}}}"),
        buf_str(&e3),
        buf_str(&e4),
    };
    const str *const scripts[] = {script};
    const size_t lens[] = {4};
    struct api api;
    api_start(&api, buf_str(&apps), scripts, lens, 1);
    struct running *r = ALLOC_ZEROED(alloc_heap(), struct running, 1);
    running_start(r, api.srv->addr, true, false, "t1");
    CHECK(noted_until(&r->h.noted, 0, 2));
    static const char *const want[] = {"web Progressing", "api Healthy"};
    EXPECT(changed_are(r, want, 2));
    struct cluster_apps got = {0};
    enum cluster_unread why;
    struct error err;
    CHECK_EQ(cluster_watch_apps(&r->w, &got, &why, &err), status_ok);
    CHECK_EQ(got.len, 2U);
    EXPECT_STR_EQ(cluster_app_revision(&got.items[1], STR("o/web")), STR("c2"));
    cluster_apps_drop(&got);
    running_stop(r);
    ALLOC_DROP(alloc_heap(), r, 1);
    api_stop(&api);
    buf_drop(&apps);
    buf_drop(&e1);
    buf_drop(&e3);
    buf_drop(&e4);
}

// A watch whose version expired lists again, which is a look at everything.
TEST(an_expired_watch_lists_again) {
    struct buf apps;
    buf_init(&apps, alloc_heap());
    item(&apps, "web", "c1", "Healthy", "5");
    const str script[] = {
        STR("{\"type\":\"ERROR\",\"object\":{\"kind\":\"Status\",\"code\":410,\"message\":\"too old resource "
            "version\"}}"),
    };
    const str *const scripts[] = {script};
    const size_t lens[] = {1};
    struct api api;
    api_start(&api, buf_str(&apps), scripts, lens, 1);
    struct running *r = ALLOC_ZEROED(alloc_heap(), struct running, 1);
    running_start(r, api.srv->addr, true, false, "t1");
    EXPECT(noted_until(&r->h.noted, 2, 0));
    running_stop(r);
    ALLOC_DROP(alloc_heap(), r, 1);
    api_stop(&api);
    buf_drop(&apps);
}

// A watch that has run a session and failed: what apps says.
static void apps_error(struct cluster_watch *w, struct buf *out) {
    struct netclient_cancel *run = netclient_cancel_new();
    struct cluster_failure f = {0};
    if (cluster_watch_session(w, run, &f) == status_ok) {
        fault("the session should have failed");
    }
    netclient_cancel_unref(run);
    cluster_watch_forget(w, &f.err);
    struct cluster_apps got = {0};
    enum cluster_unread why;
    struct error err;
    if (cluster_watch_apps(w, &got, &why, &err) == status_ok || why != cluster_unread_cant_read) {
        fault("apps should say why it can't read");
    }
    buf_put(out, error_text(&err));
}

// A cluster that turns the PC away is why there is nothing to read, said to the delivery.
TEST(a_refused_sign_in_is_why_nothing_is_read) {
    struct api api;
    api_start(&api, STR(""), nullptr, nullptr, 0);
    api.auth = "Bearer other";
    struct hooks h;
    hooks_init(&h, "t1", true);
    struct cluster_hooks hooks = hooks_of(&h);
    struct cluster_watch w;
    cluster_watch_init(&w, &hooks);
    buf_clear(&w.url);
    buf_format(&w.url, "http://%s", api.srv->addr);
    struct buf err;
    buf_init(&err, alloc_heap());
    apps_error(&w, &err);
    EXPECT(str_find(buf_str(&err), STR("can't read the cluster's Argo CD apps: the cluster answered 401")) <
           err.len);
    buf_drop(&err);
    cluster_watch_drop(&w);
    hooks_drop(&h);
    api_stop(&api);
}

// ---- Argo CD on AKS: a list, then its stream of changes, the first stream playing first

struct argo {
    struct server *srv;
    struct platform_mutex lock;
    size_t streams;
    struct buf list;
    const str *first;
    size_t first_len;
    bool first_played;
};

static void argo_answer(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)hit;
    struct argo *x = ctx;
    if (!str_eq(buf_str(&req->authorization), STR("Bearer m1"))) {
        server_answer(c, "401 Unauthorized", STR("no\n"));
        return;
    }
    str path, query;
    split_target(req, &path, &query);
    if (str_eq(path, STR("/api/v1/applications"))) {
        server_answer(c, "200 OK", buf_str(&x->list));
        return;
    }
    if (!str_eq(path, STR("/api/v1/stream/applications"))) {
        server_answer(c, "404 Not Found", STR("404 page not found\n"));
        return;
    }
    platform_mutex_lock(&x->lock);
    size_t n = ++x->streams;
    bool play = !x->first_played;
    x->first_played = true;
    platform_mutex_unlock(&x->lock);
    if (play && n == 1 && str_eq(query, STR("resourceVersion=10"))) {
        server_stream(c, x->first, x->first_len);
    } else {
        server_stream(c, nullptr, 0);
    }
}

static void argo_start(struct argo *x, const str *first, size_t first_len) {
    *x = (struct argo){.first = first, .first_len = first_len};
    platform_mutex_init(&x->lock);
    buf_init(&x->list, alloc_heap());
    buf_put(&x->list, STR("{\"metadata\":{\"resourceVersion\":\"10\"},\"items\":["));
    argo_item(&x->list, "auth", "c1", "Healthy", "10");
    buf_put(&x->list, STR("]}"));
    x->srv = server_start(argo_answer, x);
}

static size_t argo_streams(struct argo *x) {
    platform_mutex_lock(&x->lock);
    size_t n = x->streams;
    platform_mutex_unlock(&x->lock);
    return n;
}

static void argo_stop(struct argo *x) {
    server_stop(x->srv);
    buf_drop(&x->list);
    platform_mutex_finish(&x->lock);
}

// Argo CD on AKS is read through its own API: a list, then its stream of changes, each framed as
// {"result": event}, as server-sent events' data or one per line (AGT-64).
TEST(aks_is_read_through_argo_cds_own_api) {
    struct buf e1, e2;
    buf_init(&e1, alloc_heap());
    buf_init(&e2, alloc_heap());
    buf_put(&e1, STR("data: {\"result\":{\"type\":\"MODIFIED\",\"application\":"));
    argo_item(&e1, "auth", "c2", "Progressing", "11");
    buf_put(&e1, STR("}}"));
    buf_put(&e2, STR("{\"result\":{\"type\":\"ADDED\",\"application\":"));
    argo_item(&e2, "web", "c1", "Healthy", "12");
    buf_put(&e2, STR("}}"));
    const str first[] = {buf_str(&e1), STR(""), buf_str(&e2)};
    struct argo argo;
    argo_start(&argo, first, 3);

    struct hooks h;
    hooks_init(&h, "m1", true);
    struct cluster_hooks hooks = hooks_of(&h);
    struct cluster_watch fresh;
    cluster_watch_init_argo(&fresh, &hooks);
    struct cluster_apps got = {0};
    enum cluster_unread why = cluster_unread_cant_read;
    struct error err;
    EXPECT_EQ(cluster_watch_apps(&fresh, &got, &why, &err), status_failed);
    EXPECT_EQ(why, cluster_unread_aks_not);
    EXPECT_STR_EQ(error_text(&err), STR("strip-owner hasn't read AKS's Argo CD apps yet"));
    cluster_watch_drop(&fresh);
    hooks_drop(&h);

    struct running *r = ALLOC_ZEROED(alloc_heap(), struct running, 1);
    running_start(r, argo.srv->addr, true, true, "m1");
    CHECK(noted_until(&r->h.noted, 0, 2));
    static const char *const want[] = {"auth Progressing", "web Healthy"};
    EXPECT(changed_are(r, want, 2));
    CHECK_EQ(cluster_watch_apps(&r->w, &got, &why, &err), status_ok);
    CHECK_EQ(got.len, 2U);
    EXPECT(cluster_app_from(&got.items[0], STR("o/auth")));
    EXPECT_STR_EQ(cluster_app_revision(&got.items[0], STR("o/auth")), STR("c2"));
    EXPECT_STR_EQ(cluster_app_tag(&got.items[0], STR("romainecr.azurecr.io/auth")), STR("v0.1.67"));
    cluster_apps_drop(&got);
    running_stop(r);
    ALLOC_DROP(alloc_heap(), r, 1);
    argo_stop(&argo);
    buf_drop(&e1);
    buf_drop(&e2);
}

static void refuse(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx;
    (void)hit;
    (void)req;
    server_answer(c, "401 Unauthorized", STR("no\n"));
}

// AKS turning the PC away says it is AKS that can't be read.
TEST(a_refused_aks_says_so) {
    struct server *srv = server_start(refuse, nullptr);
    struct hooks h;
    hooks_init(&h, "m1", true);
    struct cluster_hooks hooks = hooks_of(&h);
    struct cluster_watch w;
    cluster_watch_init_argo(&w, &hooks);
    buf_clear(&w.url);
    buf_format(&w.url, "http://%s", srv->addr);
    struct buf err;
    buf_init(&err, alloc_heap());
    apps_error(&w, &err);
    EXPECT(str_find(buf_str(&err), STR("can't read AKS's Argo CD apps: AKS answered 401")) < err.len);
    buf_drop(&err);
    cluster_watch_drop(&w);
    hooks_drop(&h);
    server_stop(srv);
}

// A quiet Argo CD stream is ended after its span and started again from where it was, with no
// failure; the run's own end stops it at once.
TEST(a_quiet_stream_ends_after_its_span_and_starts_again) {
    struct argo argo;
    argo_start(&argo, nullptr, 0);
    struct hooks h;
    hooks_init(&h, "m1", true);
    struct cluster_hooks hooks = hooks_of(&h);
    struct cluster_watch w;
    cluster_watch_init_argo(&w, &hooks);
    buf_clear(&w.url);
    buf_format(&w.url, "http://%s", argo.srv->addr);
    w.watch_for_ms = 100;
    struct netclient_cancel *run = netclient_cancel_new();
    struct cluster_failure f = {0};
    struct buf version;
    buf_init(&version, alloc_heap());
    CHECK_EQ(cluster_watch_list(&w, run, &version, &f), status_ok);
    EXPECT_STR_EQ(buf_str(&version), STR("10"));
    for (size_t i = 0; i < 2; i++) {
        buf_clear(&version);
        EXPECT_EQ(cluster_watch_follow(&w, run, STR("10"), &version, &f), status_ok);
        EXPECT_STR_EQ(buf_str(&version), STR("10"));
    }
    EXPECT_EQ(argo_streams(&argo), 2U);
    netclient_cancel_cancel(run);
    buf_clear(&version);
    EXPECT_EQ(cluster_watch_follow(&w, run, STR("10"), &version, &f), status_failed);
    EXPECT(!f.expired);
    struct buf want;
    buf_init(&want, alloc_heap());
    buf_format(&want, "Get \"http://%s/api/v1/stream/applications?resourceVersion=10\": context canceled",
               argo.srv->addr);
    EXPECT_STR_EQ(error_text(&f.err), buf_str(&want));
    buf_drop(&want);
    buf_drop(&version);
    netclient_cancel_unref(run);
    cluster_watch_drop(&w);
    hooks_drop(&h);
    argo_stop(&argo);
}

// ---- scan.rs's tests

struct text_reader {
    str data;
    size_t at;
};

STATUS static enum status read_text(void *ctx, char *buf, size_t cap, size_t *got, struct error *err) {
    (void)err;
    struct text_reader *r = ctx;
    size_t n = r->data.len - r->at < cap ? r->data.len - r->at : cap;
    if (n > 0) {
        memcpy(buf, &r->data.ptr[r->at], n);
    }
    r->at += n;
    *got = n;
    return status_ok;
}

// Every line of data, joined by '|', and whether the scan failed as too long.
static void all_lines(str data, size_t max, struct buf *out, bool *too_long) {
    struct text_reader r = {data, 0};
    struct cluster_lines l;
    cluster_lines_init(&l, read_text, &r, max);
    str line;
    size_t n = 0;
    while (cluster_lines_next(&l, &line)) {
        if (n++ > 0) {
            buf_put(out, STR("|"));
        }
        buf_put(out, line);
    }
    *too_long = l.failed && str_eq(error_text(&l.err), STR(CLUSTER_TOO_LONG));
    if (l.failed && !*too_long) {
        fault("lines failed: %s", l.err.text);
    }
    cluster_lines_drop(&l);
}

TEST(lines_as_gos_scanner_gives_them) {
    struct buf out;
    buf_init(&out, alloc_heap());
    bool too_long;
    all_lines(STR("a\r\nb\n\nc"), 10, &out, &too_long);
    EXPECT_STR_EQ(buf_str(&out), STR("a|b||c"));
    EXPECT(!too_long);
    // A line needs room for its line feed: 9 bytes and one fit in 10, 10 don't.
    buf_clear(&out);
    all_lines(STR("123456789\nx"), 10, &out, &too_long);
    EXPECT_STR_EQ(buf_str(&out), STR("123456789|x"));
    EXPECT(!too_long);
    buf_clear(&out);
    all_lines(STR("1234567890\nx"), 10, &out, &too_long);
    EXPECT_STR_EQ(buf_str(&out), STR(""));
    EXPECT(too_long);
    buf_clear(&out);
    all_lines(STR("123456789"), 10, &out, &too_long);
    EXPECT_STR_EQ(buf_str(&out), STR("123456789"));
    EXPECT(!too_long);
    buf_clear(&out);
    all_lines(STR("1234567890"), 10, &out, &too_long);
    EXPECT_STR_EQ(buf_str(&out), STR(""));
    EXPECT(too_long);
    buf_drop(&out);
}

TEST(trim_space_as_gos) {
    EXPECT_STR_EQ(cluster_trim_space(STR(" \t\xc2\xa0x y\xe3\x80\x80\r\n")), STR("x y"));
    EXPECT_STR_EQ(cluster_trim_space(STR("\xff x \xff")), STR("\xff x \xff"));
    EXPECT_STR_EQ(cluster_trim_space(STR("   ")), STR(""));
    // An overlong space is no space.
    EXPECT_STR_EQ(cluster_trim_space(STR("\xc0\xa0x")), STR("\xc0\xa0x"));
}

// ---- An app as a delivery reads it

TEST(an_app_is_read_from_an_application_as_the_rust_read_it) {
    static const char text[] =
        "{\"metadata\":{\"name\":\"site\"},\"spec\":{\"sources\":[{\"repoURL\":\"https://forgejo.romaine.life/o/a/\"},"
        "{\"repoURL\":\"https://example.com/o/x.git\"},{\"repoURL\":\"https://github.com/o/b.git\"},"
        "{\"repoURL\":\"https://github.com/o/b/c\"}]},\"status\":{\"sync\":{\"status\":\"OutOfSync\","
        "\"revisions\":[\"r1\",\"r2\",\"r3\"]},\"health\":{\"status\":\"Degraded\",\"message\":\"m\"},"
        "\"operationState\":{\"phase\":\"Failed\",\"message\":\"said\",\"syncResult\":{\"revisions\":[\"s1\"]}},"
        "\"conditions\":[{\"type\":\"ComparisonError\",\"message\":\"bad\"},{\"type\":\"Warning\",\"message\":"
        "\"w\"}],\"summary\":{}}}";
    struct cluster_application from = {0};
    struct error err;
    CHECK_EQ(decl_json_read(&cluster_application_decl, STR(text), &from, alloc_heap(), &err), status_ok);
    struct cluster_app a;
    cluster_application_app(&from, &a);
    CHECK_EQ(a.sources.len, 2U);
    EXPECT_STR_EQ(cluster_app_revision(&a, STR("o/a")), STR("r1"));
    // Each source's revision is the one at its place among all the sources, the unread ones too.
    EXPECT_STR_EQ(cluster_app_revision(&a, STR("o/b")), STR("r3"));
    EXPECT(!cluster_app_from(&a, STR("o/x")));
    EXPECT_STR_EQ(buf_str(&a.sync), STR("OutOfSync"));
    EXPECT_STR_EQ(buf_str(&a.health_message), STR("m"));
    EXPECT_STR_EQ(buf_str(&a.operation), STR("Failed"));
    EXPECT_STR_EQ(buf_str(&a.operation_revision), STR("s1"));
    EXPECT_STR_EQ(buf_str(&a.operation_message), STR("said"));
    CHECK_EQ(a.errors.len, 1U);
    EXPECT_STR_EQ(buf_str(&a.errors.items[0]), STR("bad"));
    EXPECT(!a.images.some);
    EXPECT_STR_EQ(cluster_app_tag(&a, STR("anything")), STR(""));

    // A copy is the same, and an empty image list reads apart from none.
    struct cluster_app b;
    cluster_app_copy(&b, &a);
    EXPECT(cluster_app_same(&a, &b));
    b.images.some = true;
    EXPECT(!cluster_app_same(&a, &b));
    cluster_app_drop(&a);
    cluster_app_drop(&b);
    decl_drop(&cluster_application_decl, &from);
}

// ---- Asking Argo CD to refresh an app, and what the cluster said about it

// The home cluster's API: the list, an app's merge patch with strip-owner's own token, and the
// app's events. It keeps the patch it was sent.
struct refresher {
    struct server *srv;
    struct platform_mutex lock;
    struct buf patched; // "<authorization> <path> <body>"
    bool refuse;
};

#define REFRESHED                                                                                                      \
    "{\"metadata\":{\"name\":\"web\",\"resourceVersion\":\"11\",\"annotations\":{\"a\":\"b\","                         \
    "\"argocd.argoproj.io/refresh\":\"normal\"}},\"spec\":{\"source\":{\"repoURL\":"                                  \
    "\"https://forgejo.romaine.life/o/web.git\"}},\"status\":{\"sync\":{\"status\":\"Synced\",\"revision\":\"c1\"},"  \
    "\"health\":{\"status\":\"Healthy\"},\"reconciledAt\":\"2026-12-11T10:00:00Z\"}}"

#define EVENTS                                                                                                         \
    "{\"items\":[{\"reason\":\"OperationCompleted\",\"message\":\"Sync operation to c1 succeeded\","                   \
    "\"lastTimestamp\":\"2026-12-11T10:05:00Z\"},{\"reason\":\"ResourceUpdated\",\"message\":\"Updated sync status: "   \
    "-> OutOfSync\",\"lastTimestamp\":\"2026-12-11T10:01:00Z\"},{\"reason\":\"ComparisonError\",\"message\":"         \
    "\"repository not accessible\",\"eventTime\":\"2026-12-11T10:03:00.000000Z\"}]}"

static void refresher_answer(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)hit;
    struct refresher *x = ctx;
    str path, query;
    split_target(req, &path, &query);
    str method = buf_str(&req->method);
    str auth = buf_str(&req->authorization);
    if (str_eq(method, STR("GET")) && str_eq(path, STR("/apis/argoproj.io/v1alpha1/namespaces/argocd/applications")) &&
        str_eq(auth, STR("Bearer t1"))) {
        struct buf list;
        buf_init(&list, alloc_heap());
        buf_put(&list, STR("{\"metadata\":{\"resourceVersion\":\"10\"},\"items\":["));
        item(&list, "web", "c1", "Healthy", "5");
        buf_put(&list, STR("]}"));
        server_answer(c, "200 OK", buf_str(&list));
        buf_drop(&list);
        return;
    }
    if (str_eq(method, STR("PATCH")) &&
        str_eq(path, STR("/apis/argoproj.io/v1alpha1/namespaces/argocd/applications/web"))) {
        platform_mutex_lock(&x->lock);
        buf_clear(&x->patched);
        buf_format(&x->patched, "%.*s %.*s %.*s", (int)auth.len, auth.ptr, (int)path.len, path.ptr,
                   (int)req->body.len, req->body.ptr);
        bool refuse = x->refuse;
        platform_mutex_unlock(&x->lock);
        if (refuse || !str_eq(auth, STR("Bearer rt"))) {
            server_answer(c, "422 Unprocessable Entity",
                          STR("{\"message\":\"strip-owner may change no annotation but argocd.argoproj.io/refresh\"}"));
            return;
        }
        server_answer(c, "200 OK", STR(REFRESHED));
        return;
    }
    if (str_eq(method, STR("GET")) && str_eq(path, STR("/api/v1/namespaces/argocd/events")) &&
        str_eq(query, STR("fieldSelector=involvedObject.kind%3DApplication%2CinvolvedObject.name%3Dweb")) &&
        str_eq(auth, STR("Bearer t1"))) {
        server_answer(c, "200 OK", STR(EVENTS));
        return;
    }
    server_answer(c, "404 Not Found", STR("404 page not found\n"));
}

// A watch of a stand-in home cluster, its apps read.
static void refresher_start(struct refresher *x, struct hooks *h, struct cluster_watch *w) {
    *x = (struct refresher){0};
    platform_mutex_init(&x->lock);
    buf_init(&x->patched, alloc_heap());
    x->srv = server_start(refresher_answer, x);
    hooks_init(h, "t1", true);
    struct cluster_hooks hooks = hooks_of(h);
    cluster_watch_init(w, &hooks);
    buf_clear(&w->url);
    buf_format(&w->url, "http://%s", x->srv->addr);
    struct netclient_cancel *run = netclient_cancel_new();
    struct buf version;
    buf_init(&version, alloc_heap());
    struct cluster_failure f = {0};
    if (cluster_watch_list(w, run, &version, &f) != status_ok) {
        fault("the list failed: %s", f.err.text);
    }
    buf_drop(&version);
    netclient_cancel_unref(run);
}

static void refresher_stop(struct refresher *x, struct hooks *h, struct cluster_watch *w) {
    cluster_watch_drop(w);
    hooks_drop(h);
    server_stop(x->srv);
    buf_drop(&x->patched);
    platform_mutex_finish(&x->lock);
}

// A refresh is the refresh annotation alone, sent as a merge patch with the token given; the app
// as the cluster answered is the watch's at once, a change passed on, with when Argo CD had last
// compared it.
TEST(a_refresh_sets_the_annotation_with_its_own_token) {
    struct refresher x;
    struct hooks h;
    struct cluster_watch w;
    refresher_start(&x, &h, &w);
    struct netclient_cancel *cancel = netclient_cancel_new();
    struct buf before;
    buf_init(&before, alloc_heap());
    bool asked = true;
    struct error err;
    // An app the watch hasn't read is none of the home cluster's: nothing is sent.
    CHECK_EQ(cluster_watch_refresh(&w, cancel, STR("rt"), STR("other"), &asked, &before, &err), status_ok);
    EXPECT(!asked);
    EXPECT_EQ(x.patched.len, 0U);
    CHECK_EQ(cluster_watch_refresh(&w, cancel, STR("rt"), STR("web"), &asked, &before, &err), status_ok);
    EXPECT(asked);
    EXPECT_STR_EQ(buf_str(&before), STR("2026-12-11T10:00:00Z"));
    EXPECT_STR_EQ(buf_str(&x.patched),
                  STR("Bearer rt /apis/argoproj.io/v1alpha1/namespaces/argocd/applications/web "
                      "{\"metadata\":{\"annotations\":{\"argocd.argoproj.io/refresh\":\"normal\"}}}"));
    static const char *const want[] = {"web Healthy"};
    EXPECT(changed_are_of(&h, want, 1));
    struct cluster_apps got = {0};
    enum cluster_unread why;
    CHECK_EQ(cluster_watch_apps(&w, &got, &why, &err), status_ok);
    CHECK_EQ(got.len, 1U);
    EXPECT_STR_EQ(buf_str(&got.items[0].refresh), STR("normal"));
    EXPECT_STR_EQ(buf_str(&got.items[0].reconciled), STR("2026-12-11T10:00:00Z"));
    cluster_apps_drop(&got);

    // A refused patch says what the cluster said.
    platform_mutex_lock(&x.lock);
    x.refuse = true;
    platform_mutex_unlock(&x.lock);
    EXPECT_EQ(cluster_watch_refresh(&w, cancel, STR("rt"), STR("web"), &asked, &before, &err), status_failed);
    str text = error_text(&err);
    EXPECT(str_find(text, STR("asking Argo CD to refresh web: the cluster answered 422")) < text.len);
    EXPECT(str_find(text, STR("may change no annotation")) < text.len);
    netclient_cancel_unref(cancel);
    buf_drop(&before);
    refresher_stop(&x, &h, &w);
}

// AKS's Argo CD polls Git itself: a watch of it asks nothing.
TEST(a_watch_of_aks_asks_no_refresh) {
    struct hooks h;
    hooks_init(&h, "m1", true);
    struct cluster_hooks hooks = hooks_of(&h);
    struct cluster_watch w;
    cluster_watch_init_argo(&w, &hooks);
    struct buf before;
    buf_init(&before, alloc_heap());
    bool asked = true;
    struct error err;
    CHECK_EQ(cluster_watch_refresh(&w, nullptr, STR("rt"), STR("web"), &asked, &before, &err), status_ok);
    EXPECT(!asked);
    buf_drop(&before);
    cluster_watch_drop(&w);
    hooks_drop(&h);
}

// An app's events are read with the watch's token, oldest first, whichever time the event carries.
TEST(an_apps_events_are_its_lines_oldest_first) {
    struct refresher x;
    struct hooks h;
    struct cluster_watch w;
    refresher_start(&x, &h, &w);
    struct netclient_cancel *cancel = netclient_cancel_new();
    struct buf out;
    buf_init(&out, alloc_heap());
    struct error err;
    CHECK_EQ(cluster_watch_events(&w, cancel, STR("web"), &out, &err), status_ok);
    EXPECT_STR_EQ(buf_str(&out), STR("ResourceUpdated: Updated sync status: -> OutOfSync\n"
                                     "ComparisonError: repository not accessible\n"
                                     "OperationCompleted: Sync operation to c1 succeeded\n"));
    buf_clear(&out);
    EXPECT_EQ(cluster_watch_events(&w, cancel, STR("nope"), &out, &err), status_failed);
    str text = error_text(&err);
    EXPECT(str_find(text, STR("reading nope's events: the cluster answered 404")) < text.len);
    netclient_cancel_unref(cancel);
    buf_drop(&out);
    refresher_stop(&x, &h, &w);
}

// The refresh annotation is part of an app a delivery reads; when Argo CD last compared it is
// kept but tells a delivery nothing new on its own.
TEST(a_refresh_asked_reads_apart_and_a_comparison_alone_does_not) {
    struct cluster_application from = {0};
    struct error err;
    CHECK_EQ(decl_json_read(&cluster_application_decl, STR(REFRESHED), &from, alloc_heap(), &err), status_ok);
    struct cluster_app a;
    cluster_application_app(&from, &a);
    EXPECT_STR_EQ(buf_str(&a.refresh), STR("normal"));
    EXPECT_STR_EQ(buf_str(&a.reconciled), STR("2026-12-11T10:00:00Z"));
    struct cluster_app b;
    cluster_app_copy(&b, &a);
    EXPECT(cluster_app_same(&a, &b));
    buf_clear(&b.reconciled);
    buf_put(&b.reconciled, STR("2026-12-11T10:00:01Z"));
    EXPECT(cluster_app_same(&a, &b));
    buf_clear(&b.refresh);
    EXPECT(!cluster_app_same(&a, &b));
    cluster_app_drop(&a);
    cluster_app_drop(&b);
    decl_drop(&cluster_application_decl, &from);
}
