// The watch: one list and then a watch of the cluster's Applications, for as long as something
// wants them.
#include "internal.h"
#include "cluster_doors.h"
#include "platform/core.h"
#include <retry.h>

#define APPLICATIONS "/apis/argoproj.io/v1alpha1/namespaces/argocd/applications"

// Argo CD's own API: the list, and the stream of changes after it.
#define ARGO_LIST "/api/v1/applications"
#define ARGO_STREAM "/api/v1/stream/applications"

// How long one watch asks to stay open. The Gateway ends a stream it has sent nothing on for 5
// minutes, and the API sends a bookmark about once a minute.
static constexpr uint64_t watch_for_ms = 4ULL * 60 * 1000;

// A watch's body may be quiet until the API or the deadline ends it: Go's client had no idle
// limit, so this one is past both, at the Gateway's own 5 minutes.
static constexpr uint64_t watch_idle_ms = 5ULL * 60 * 1000;

// Reaching the cluster again after a failure: the pause doubles from 1 s to 30 s, and after 10
// minutes of failing the watch gives up, says why, and waits until something asks for the apps
// again (cluster_watch_wake: a delivery asked for, or a delivery's timed look).
static constexpr uint64_t retry_first_ms = 1000;
static constexpr uint64_t retry_most_ms = 30ULL * 1000;
static constexpr uint64_t retry_limit_ms = 10ULL * 60 * 1000;
static const struct retry_plan reach_home = {.what = STR("reaching the cluster"),
                                             .limit_ms = retry_limit_ms,
                                             .first_pause_ms = retry_first_ms,
                                             .max_pause_ms = retry_most_ms};
static const struct retry_plan reach_aks = {.what = STR("reaching AKS"),
                                            .limit_ms = retry_limit_ms,
                                            .first_pause_ms = retry_first_ms,
                                            .max_pause_ms = retry_most_ms};

// The longest line a watch's body may send, and an Argo CD stream's: Go's scanner buffers.
static constexpr size_t watch_line_max = (size_t)4 << 20;
static constexpr size_t stream_line_max = (size_t)16 << 20;

// ---- Apps by name

// Where name is in apps, or where it would go; *found says which.
static size_t apps_find(const struct cluster_apps *apps, str name, bool *found) {
    size_t lo = 0, hi = apps->len;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        int c = str_compare(buf_str(&apps->items[mid].name), name);
        if (c == 0) {
            *found = true;
            return mid;
        }
        if (c < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    *found = false;
    return lo;
}

// Puts a (now the list's) in apps under its name, in place of any app of that name.
static void apps_put(struct cluster_apps *apps, struct cluster_app *a) {
    bool found;
    size_t at = apps_find(apps, buf_str(&a->name), &found);
    if (found) {
        cluster_app_drop(&apps->items[at]);
        apps->items[at] = *a;
        return;
    }
    (void)DECL_PUSH(*apps, alloc_heap());
    for (size_t i = apps->len - 1; i > at; i--) {
        apps->items[i] = apps->items[i - 1];
    }
    apps->items[at] = *a;
}

static void apps_remove(struct cluster_apps *apps, size_t at) {
    cluster_app_drop(&apps->items[at]);
    for (size_t i = at; i + 1 < apps->len; i++) {
        apps->items[i] = apps->items[i + 1];
    }
    apps->len--;
}

// ---- The watch

void cluster_watch_init(struct cluster_watch *w, const struct cluster_hooks *hooks) {
    *w = (struct cluster_watch){.hooks = *hooks, .watch_for_ms = watch_for_ms};
    buf_init(&w->url, alloc_heap());
    buf_put(&w->url, STR(CLUSTER_API_URL));
    // One attempt per call, as Go's plain client made: the run's own pauses retry.
    w->own_http = netclient_client_new(&(struct netclient_options){.no_retry = true});
    w->http = w->own_http;
    platform_mutex_init(&w->wake_lock);
    platform_mutex_init(&w->state_lock);
}

void cluster_watch_init_argo(struct cluster_watch *w, const struct cluster_hooks *hooks) {
    cluster_watch_init(w, hooks);
    w->argo = true;
    buf_clear(&w->url);
    buf_put(&w->url, STR(CLUSTER_AKS_URL));
}

void cluster_watch_drop(struct cluster_watch *w) {
    if (w->waiter != nullptr) {
        netclient_cancel_unref(w->waiter);
    }
    cluster_apps_drop(&w->apps);
    buf_drop(&w->url);
    netclient_client_free(w->own_http);
    platform_mutex_finish(&w->wake_lock);
    platform_mutex_finish(&w->state_lock);
}

void cluster_watch_wake(struct cluster_watch *w) {
    platform_mutex_lock(&w->wake_lock);
    if (w->waiter != nullptr) {
        netclient_cancel_cancel(w->waiter);
        netclient_cancel_unref(w->waiter);
        w->waiter = nullptr;
    } else {
        w->pending = true;
    }
    platform_mutex_unlock(&w->wake_lock);
}

// Waits for a wake, or for run to end.
static void wait_for_wake(struct cluster_watch *w, struct netclient_cancel *run) {
    platform_mutex_lock(&w->wake_lock);
    if (w->pending) {
        w->pending = false;
        platform_mutex_unlock(&w->wake_lock);
        return;
    }
    struct netclient_cancel *waiter = netclient_cancel_child(run);
    w->waiter = netclient_cancel_ref(waiter);
    platform_mutex_unlock(&w->wake_lock);
    (void)netclient_cancel_wait(waiter);
    platform_mutex_lock(&w->wake_lock);
    if (w->waiter == waiter) {
        netclient_cancel_unref(w->waiter);
        w->waiter = nullptr;
    }
    platform_mutex_unlock(&w->wake_lock);
    netclient_cancel_unref(waiter);
}

// Names the cluster it reads, for what it says.
static const char *place(const struct cluster_watch *w) {
    return w->argo ? "AKS" : "the cluster";
}

STATUS enum status cluster_watch_apps(struct cluster_watch *w, struct cluster_apps *out, enum cluster_unread *why,
                                      struct error *err) {
    platform_mutex_lock(&w->state_lock);
    if (!w->read) {
        if (w->failed) {
            *why = cluster_unread_cant_read;
            error_set(err, "strip-owner can't read %s's Argo CD apps: %s", place(w), w->last.text);
        } else if (w->argo) {
            *why = cluster_unread_aks_not;
            error_set(err, "strip-owner hasn't read AKS's Argo CD apps yet");
        } else {
            *why = cluster_unread_not;
            error_set(err, "strip-owner hasn't read the cluster's Argo CD apps yet");
        }
        platform_mutex_unlock(&w->state_lock);
        return status_failed;
    }
    for (size_t i = 0; i < w->apps.len; i++) {
        cluster_app_copy(DECL_PUSH(*out, alloc_heap()), &w->apps.items[i]);
    }
    platform_mutex_unlock(&w->state_lock);
    return status_ok;
}

// The run's cancel, which retry's pauses follow: its end ends them.
static bool run_ended(void *run) {
    return netclient_cancel_ended(run) != netclient_ended_not;
}

static bool run_pause(void *run, uint64_t ms) {
    return netclient_cancel_sleep(run, ms) != netclient_ended_not;
}

static const struct retry_follow follows_run = {.ended = run_ended, .pause = run_pause};

// One try at the watch: a list and its watches, until it is no longer wanted, or fails.
struct reaching {
    struct cluster_watch *w;
    struct netclient_cancel *run;
    bool lasted; // it failed after following the cluster for a while: start again from the first pause
};

static enum retry_try reach_once(void *context, uint32_t attempt, struct error *err) {
    (void)attempt;
    struct reaching *r = context;
    if (!r->w->hooks.wanted(r->w->hooks.ctx)) {
        return retry_done;
    }
    uint64_t started = platform_timer_ms();
    struct cluster_failure f = {0};
    enum status ended = cluster_watch_session(r->w, r->run, &f);
    if (netclient_cancel_ended(r->run) != netclient_ended_not || ended == status_ok || f.expired) {
        return retry_done;
    }
    cluster_watch_forget(r->w, &f.err);
    if (platform_timer_ms() - started > retry_most_ms) {
        r->lasted = true;
        return retry_done;
    }
    *err = f.err;
    return retry_again;
}

void cluster_watch_run(struct cluster_watch *w, struct netclient_cancel *run) {
    struct retry_stop *stop = retry_stop_following(&follows_run, run);
    while (netclient_cancel_ended(run) == netclient_ended_not) {
        if (!w->hooks.wanted(w->hooks.ctx)) {
            cluster_watch_forget(w, nullptr);
            wait_for_wake(w, run);
            continue;
        }
        struct reaching r = {.w = w, .run = run};
        struct error why;
        if (retry_run(w->argo ? &reach_aks : &reach_home, stop, reach_once, &r, &why) != status_ok) {
            if (netclient_cancel_ended(run) != netclient_ended_not) {
                break;
            }
            cluster_watch_forget(w, &why);
            wait_for_wake(w, run);
            continue;
        }
        if (r.lasted && !retry_pause(stop, retry_first_ms)) {
            break;
        }
    }
    retry_stop_free(stop);
}

void cluster_watch_forget(struct cluster_watch *w, const struct error *why) {
    platform_mutex_lock(&w->state_lock);
    w->read = false;
    w->failed = why != nullptr;
    if (why != nullptr) {
        w->last = *why;
    }
    cluster_apps_drop(&w->apps);
    platform_mutex_unlock(&w->state_lock);
}

STATUS enum status cluster_watch_session(struct cluster_watch *w, struct netclient_cancel *run,
                                         struct cluster_failure *f) {
    struct buf version, reached;
    buf_init(&version, alloc_heap());
    buf_init(&reached, alloc_heap());
    enum status s = cluster_watch_list(w, run, &version, f);
    if (s == status_ok) {
        w->hooks.listed(w->hooks.ctx);
    }
    while (s == status_ok && w->hooks.wanted(w->hooks.ctx)) {
        buf_clear(&reached);
        s = cluster_watch_follow(w, run, buf_str(&version), &reached, f);
        struct buf t = version;
        version = reached;
        reached = t;
    }
    buf_drop(&version);
    buf_drop(&reached);
    return s;
}

// A failure in the words given.
STATUS [[gnu::format(printf, 2, 3)]] static enum status fail(struct cluster_failure *f, const char *format, ...) {
    va_list args;
    va_start(args, format);
    struct buf text;
    buf_init(&text, alloc_heap());
    buf_vformat(&text, format, args);
    va_end(args);
    f->expired = false;
    error_set(&f->err, "%.*s", (int)text.len, text.ptr);
    buf_drop(&text);
    return status_failed;
}

// Up to max bytes of the rest of r's body, appended to out; a failure ends it.
static void read_some(struct netclient_response *r, struct buf *out, size_t max) {
    char chunk[512];
    while (out->len < max) {
        size_t want = max - out->len < sizeof chunk ? max - out->len : sizeof chunk;
        size_t got = 0;
        struct netclient_error ignored;
        if (netclient_response_read(r, chunk, want, &got, &ignored) != status_ok || got == 0) {
            return;
        }
        buf_put(out, (str){chunk, got});
    }
}

// A call to the API at the watch's url and path, answered 200, or why not. token is the bearer
// token sent, "" for the watch's own; a body is sent as a JSON merge patch.
STATUS static enum status call(struct cluster_watch *w, struct netclient_cancel *cancel, str method, str token,
                               str path, const str *body, uint64_t idle_ms, struct netclient_response **out,
                               struct cluster_failure *f) {
    struct buf own, auth, url;
    buf_init(&own, alloc_heap());
    if (token.len == 0) {
        if (w->hooks.token(w->hooks.ctx, cancel, &own, &f->err) != status_ok) {
            buf_drop(&own);
            f->expired = false;
            return status_failed;
        }
        token = buf_str(&own);
    }
    buf_init(&auth, alloc_heap());
    buf_init(&url, alloc_heap());
    buf_format(&auth, "Bearer %.*s", (int)token.len, token.ptr);
    buf_put(&url, buf_str(&w->url));
    buf_put(&url, path);
    struct netclient_header h[] = {
        {STR("Authorization"), buf_str(&auth)},
        {STR("Content-Type"), STR("application/merge-patch+json")},
    };
    struct netclient_request req = {
        .method = method,
        .url = buf_str(&url),
        .headers = h,
        .header_count = body != nullptr ? 2 : 1,
        .has_body = body != nullptr,
        .body = body != nullptr ? *body : STR(""),
        // Setting an annotation to the value it has is harmless twice.
        .replay = netclient_replay_idempotent,
        .cancel = cancel,
        .idle_ms = idle_ms,
    };
    struct netclient_error ne;
    // Through the watch's door (doors.h), or to a test's own server on loopback.
    struct decl_door_test test;
    bool stand_in = decl_door_stand_in(req.url, &test);
    enum status s = w->argo ? cluster_door_argo(stand_in ? &test : nullptr, w->http, &req, out, &ne)
                            : cluster_door_home(stand_in ? &test : nullptr, w->http, &req, out, &ne);
    buf_drop(&own);
    buf_drop(&auth);
    buf_drop(&url);
    if (s != status_ok) {
        str text = netclient_error_text(&ne);
        return fail(f, "%.*s", (int)text.len, text.ptr);
    }
    uint16_t status = netclient_response_status(*out);
    if (status == 200) {
        return status_ok;
    }
    struct buf answer;
    buf_init(&answer, alloc_heap());
    read_some(*out, &answer, 512);
    if (status == 410) {
        f->expired = true;
        error_set(&f->err, "the watch's version expired");
        s = status_failed;
    } else {
        str line = netclient_response_status_line(*out);
        str trimmed = cluster_trim_space(buf_str(&answer));
        s = fail(f, "%s answered %.*s: %.*s", place(w), (int)line.len, line.ptr, (int)trimmed.len, trimmed.ptr);
    }
    buf_drop(&answer);
    netclient_response_free(*out);
    *out = nullptr;
    return s;
}

// A GET of the Applications (Argo CD's API names its own path in query), with the watch's token.
STATUS static enum status get(struct cluster_watch *w, struct netclient_cancel *cancel, str query, uint64_t idle_ms,
                              struct netclient_response **out, struct cluster_failure *f) {
    struct buf path;
    buf_init(&path, alloc_heap());
    if (!w->argo) {
        buf_put(&path, STR(APPLICATIONS));
    }
    buf_put(&path, query);
    enum status s = call(w, cancel, STR("GET"), STR(""), buf_str(&path), nullptr, idle_ms, out, f);
    buf_drop(&path);
    return s;
}

// A call's whole answer read as decl reads one value, or why not; what says what was asked.
STATUS static enum status read_answer(struct netclient_response *resp, const struct decl_type *decl, void *out,
                                      const char *what, struct error *err) {
    struct buf data;
    buf_init(&data, alloc_heap());
    struct netclient_error read_err;
    enum status s = netclient_response_read_all(resp, &data, &read_err);
    netclient_response_free(resp);
    if (s != status_ok) {
        str text = netclient_error_text(&read_err);
        error_set(err, "reading %s: %.*s", what, (int)text.len, text.ptr);
    } else {
        struct error why;
        s = decl_json_read(decl, buf_str(&data), out, alloc_heap(), &why);
        if (s != status_ok) {
            error_set(err, "reading %s: %s", what, why.text);
        }
    }
    buf_drop(&data);
    return s;
}

static void apply(struct cluster_watch *w, str kind, struct cluster_app *a);

STATUS enum status cluster_watch_refresh(struct cluster_watch *w, struct netclient_cancel *cancel, str token, str app,
                                         bool *asked, struct buf *before, struct error *err) {
    *asked = false;
    if (w->argo) {
        return status_ok;
    }
    platform_mutex_lock(&w->state_lock);
    bool found = false;
    if (w->read) {
        (void)apps_find(&w->apps, app, &found);
    }
    platform_mutex_unlock(&w->state_lock);
    if (!found) {
        return status_ok;
    }
    struct buf path;
    buf_init(&path, alloc_heap());
    buf_format(&path, APPLICATIONS "/%.*s", (int)app.len, app.ptr);
    str body = STR("{\"metadata\":{\"annotations\":{\"" CLUSTER_REFRESH_KEY "\":\"" CLUSTER_REFRESH_NORMAL "\"}}}");
    struct netclient_response *resp;
    struct cluster_failure f = {0};
    enum status s = call(w, cancel, STR("PATCH"), token, buf_str(&path), &body, 0, &resp, &f);
    buf_drop(&path);
    if (s != status_ok) {
        error_set(err, "asking Argo CD to refresh %.*s: %s", (int)app.len, app.ptr, f.err.text);
        return status_failed;
    }
    *asked = true;
    struct cluster_application got = {0};
    if (read_answer(resp, &cluster_application_decl, &got, "the refreshed app", err) != status_ok) {
        // Asked, all the same: the watch reads the app as it changes.
        buf_put(before, STR(""));
        return status_ok;
    }
    struct cluster_app a;
    cluster_application_app(&got, &a);
    buf_put(before, buf_str(&a.reconciled));
    decl_drop(&cluster_application_decl, &got);
    apply(w, STR("MODIFIED"), &a);
    return status_ok;
}

STATUS enum status cluster_watch_events(struct cluster_watch *w, struct netclient_cancel *cancel, str app,
                                        struct buf *out, struct error *err) {
    struct buf path;
    buf_init(&path, alloc_heap());
    buf_format(&path,
               "/api/v1/namespaces/argocd/events?fieldSelector=involvedObject.kind%%3DApplication%%2C"
               "involvedObject.name%%3D%.*s",
               (int)app.len, app.ptr);
    struct netclient_response *resp;
    struct cluster_failure f = {0};
    enum status s = call(w, cancel, STR("GET"), STR(""), buf_str(&path), nullptr, 0, &resp, &f);
    buf_drop(&path);
    if (s != status_ok) {
        error_set(err, "reading %.*s's events: %s", (int)app.len, app.ptr, f.err.text);
        return status_failed;
    }
    struct cluster_kube_events events = {0};
    if (read_answer(resp, &cluster_kube_events_decl, &events, "the app's events", err) != status_ok) {
        return status_failed;
    }
    cluster_events_lines(&events, out);
    decl_drop(&cluster_kube_events_decl, &events);
    return status_ok;
}

STATUS enum status cluster_watch_list(struct cluster_watch *w, struct netclient_cancel *run, struct buf *version,
                                      struct cluster_failure *f) {
    struct netclient_response *resp;
    if (get(w, run, w->argo ? STR(ARGO_LIST) : STR(""), 0, &resp, f) != status_ok) {
        return status_failed;
    }
    struct buf data;
    buf_init(&data, alloc_heap());
    struct netclient_error read_err;
    bool read_failed = netclient_response_read_all(resp, &data, &read_err) != status_ok;
    netclient_response_free(resp);
    // The first value of the body, as Go's json.Decoder reads it: a body cut short fails with why
    // it was cut, and an empty one with EOF.
    struct cluster_list list = {0};
    size_t used = 0;
    bool found = false;
    struct error err;
    enum status s = decl_json_read_next(&cluster_list_decl, buf_str(&data), &list, &used, &found, alloc_heap(), &err);
    buf_drop(&data);
    if (s != status_ok || !found) {
        if (read_failed) {
            str text = netclient_error_text(&read_err);
            return fail(f, "reading the cluster's apps: %.*s", (int)text.len, text.ptr);
        }
        return fail(f, "reading the cluster's apps: %s", s != status_ok ? err.text : "EOF");
    }
    struct cluster_apps apps = {0};
    for (size_t i = 0; i < list.items.len; i++) {
        struct cluster_app a;
        cluster_application_app(&list.items.items[i], &a);
        apps_put(&apps, &a);
    }
    buf_put(version, buf_str(&list.metadata.resource_version));
    decl_drop(&cluster_list_decl, &list);
    platform_mutex_lock(&w->state_lock);
    cluster_apps_drop(&w->apps);
    w->apps = apps;
    w->read = true;
    w->failed = false;
    platform_mutex_unlock(&w->state_lock);
    return status_ok;
}

// Records one change, and passes it on when a delivery would read it differently.
static void apply(struct cluster_watch *w, str kind, struct cluster_app *a) {
    bool deleted = str_eq(kind, STR("DELETED"));
    platform_mutex_lock(&w->state_lock);
    bool found;
    size_t at = apps_find(&w->apps, buf_str(&a->name), &found);
    bool changed = deleted || !found || !cluster_app_same(&w->apps.items[at], a);
    if (deleted) {
        if (found) {
            apps_remove(&w->apps, at);
        }
    } else {
        struct cluster_app copy;
        cluster_app_copy(&copy, a);
        apps_put(&w->apps, &copy);
    }
    platform_mutex_unlock(&w->state_lock);
    if (changed) {
        w->hooks.changed(w->hooks.ctx, a);
    }
    cluster_app_drop(a);
}

// A body's bytes, for the line scanner.
STATUS static enum status read_body(void *ctx, char *buf, size_t cap, size_t *got, struct error *err) {
    struct netclient_error ne;
    if (netclient_response_read(ctx, buf, cap, got, &ne) != status_ok) {
        str text = netclient_error_text(&ne);
        error_set(err, "%.*s", (int)text.len, text.ptr);
        return status_failed;
    }
    return status_ok;
}

// Follows Argo CD's changes from version for the watch's span, and says the version reached. Argo
// CD sends no bookmarks, so a stream is ended here after its span and started again from where it
// was. It frames each change as {"result": event}, as a server-sent event's data where it streams
// those (argo-cd server/application/application.proto, Watch).
STATUS static enum status stream(struct cluster_watch *w, struct netclient_cancel *run, str version,
                                 struct buf *reached, struct cluster_failure *f) {
    struct buf at, query;
    buf_init(&at, alloc_heap());
    buf_init(&query, alloc_heap());
    buf_put(&at, version);
    struct netclient_cancel *cancel = netclient_cancel_child_with_timeout(run, w->watch_for_ms);
    buf_format(&query, ARGO_STREAM "?resourceVersion=%.*s", (int)version.len, version.ptr);
    struct netclient_response *resp = nullptr;
    enum status s = get(w, cancel, buf_str(&query), watch_idle_ms, &resp, f);
    buf_drop(&query);
    if (s != status_ok) {
        if (netclient_cancel_ended(cancel) == netclient_ended_deadline) {
            s = status_ok;
            buf_put(reached, buf_str(&at));
        }
        netclient_cancel_unref(cancel);
        buf_drop(&at);
        return s;
    }
    struct cluster_lines lines;
    cluster_lines_init(&lines, read_body, resp, stream_line_max);
    str line;
    while (s == status_ok && cluster_lines_next(&lines, &line)) {
        if (str_starts_with(line, STR("data:"))) {
            line = str_slice(line, 5, line.len - 5);
        }
        line = cluster_trim_space(line);
        if (!str_starts_with(line, STR("{"))) {
            continue;
        }
        struct cluster_argo_event e = {0};
        struct error err;
        if (decl_json_read(&cluster_argo_event_decl, line, &e, alloc_heap(), &err) != status_ok) {
            s = fail(f, "AKS's Argo CD sent something unreadable: %s", err.text);
            break;
        }
        if (e.error.some) {
            s = fail(f, "AKS's Argo CD watch failed: %.*s", (int)e.error.value.message.len,
                     e.error.value.message.ptr);
        } else if (e.result.some) {
            const struct cluster_application *app = &e.result.value.application;
            if (app->metadata.resource_version.len > 0) {
                buf_clear(&at);
                buf_put(&at, buf_str(&app->metadata.resource_version));
            }
            struct cluster_app a;
            cluster_application_app(app, &a);
            apply(w, buf_str(&e.result.value.type), &a);
        }
        decl_drop(&cluster_argo_event_decl, &e);
    }
    if (s == status_ok && lines.failed && netclient_cancel_ended(cancel) != netclient_ended_deadline) {
        s = fail(f, "%s", lines.err.text);
    }
    if (s == status_ok) {
        buf_put(reached, buf_str(&at));
    }
    cluster_lines_drop(&lines);
    netclient_response_free(resp);
    netclient_cancel_unref(cancel);
    buf_drop(&at);
    return s;
}

STATUS enum status cluster_watch_follow(struct cluster_watch *w, struct netclient_cancel *run, str version,
                                        struct buf *reached, struct cluster_failure *f) {
    if (w->argo) {
        return stream(w, run, version, reached, f);
    }
    struct buf at, query;
    buf_init(&at, alloc_heap());
    buf_init(&query, alloc_heap());
    buf_put(&at, version);
    buf_format(&query, "?watch=1&allowWatchBookmarks=true&timeoutSeconds=%llu&resourceVersion=%.*s",
               (unsigned long long)(watch_for_ms / 1000), (int)version.len, version.ptr);
    struct netclient_response *resp = nullptr;
    enum status s = get(w, run, buf_str(&query), watch_idle_ms, &resp, f);
    buf_drop(&query);
    if (s != status_ok) {
        buf_drop(&at);
        return s;
    }
    struct cluster_lines lines;
    cluster_lines_init(&lines, read_body, resp, watch_line_max);
    str line;
    while (s == status_ok && cluster_lines_next(&lines, &line)) {
        struct cluster_event e = {0};
        struct error err;
        if (decl_json_read(&cluster_event_decl, line, &e, alloc_heap(), &err) != status_ok) {
            s = fail(f, "the cluster sent something unreadable: %s", err.text);
            break;
        }
        str type = buf_str(&e.type);
        if (str_eq(type, STR("ERROR"))) {
            // What can be read of the status, and nothing when it can't be.
            struct cluster_error_status status = {0};
            if (decl_json_read(&cluster_error_status_decl, buf_str(&e.object), &status, alloc_heap(), &err) !=
                status_ok) {
                status = (struct cluster_error_status){0};
            }
            if (status.code == 410) {
                f->expired = true;
                error_set(&f->err, "the watch's version expired");
                s = status_failed;
            } else {
                s = fail(f, "the cluster's watch failed: %.*s", (int)status.message.len, status.message.ptr);
            }
            decl_drop(&cluster_error_status_decl, &status);
            decl_drop(&cluster_event_decl, &e);
            break;
        }
        struct cluster_application item = {0};
        if (decl_json_read(&cluster_application_decl, buf_str(&e.object), &item, alloc_heap(), &err) != status_ok) {
            s = fail(f, "the cluster sent an unreadable app: %s", err.text);
            decl_drop(&cluster_event_decl, &e);
            break;
        }
        buf_clear(&at);
        buf_put(&at, buf_str(&item.metadata.resource_version));
        if (!str_eq(type, STR("BOOKMARK"))) {
            struct cluster_app a;
            cluster_application_app(&item, &a);
            apply(w, type, &a);
        }
        decl_drop(&cluster_application_decl, &item);
        decl_drop(&cluster_event_decl, &e);
    }
    if (s == status_ok && lines.failed) {
        s = fail(f, "%s", lines.err.text);
    }
    if (s == status_ok) {
        buf_put(reached, buf_str(&at));
    }
    cluster_lines_drop(&lines);
    netclient_response_free(resp);
    buf_drop(&at);
    return s;
}
