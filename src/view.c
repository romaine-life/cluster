// The cluster in the terminal (kb world-service-views): ix/view-kit's view of a service, over its named calls. The list has
// a line for each application, or for each fault; the one he is on is read whole beside it.
#include <base/dates.h>
#include <platform/core.h>
#include <platform/system.h>
#include <stdatomic.h>
#include <view_kit_service.h>

#include "screen.h"
#include "state.h"

#define VIEW_APPS "apps"
#define VIEW_FAULTS "faults"

static const char *const view_app_columns[] = {"state", "since", "commit", "repo"};
static const char *const view_fault_columns[] = {"state", "since", "why"};

static const struct vk_type_view view_types[] = {
    {.type = VIEW_APPS,
     .columns = view_app_columns,
     .column_count = CLUSTER_COUNT(view_app_columns),
     .read = vk_service_read,
     .key_name = "app"},
    {.type = VIEW_FAULTS,
     .columns = view_fault_columns,
     .column_count = CLUSTER_COUNT(view_fault_columns),
     .read = vk_service_read,
     .key_name = "app or pod"},
};

static const struct cluster_apps_ask view_apps = {};
static const struct cluster_faults_ask view_faults = {};
static const struct vk_call_type view_calls[] = {
    {.type = VIEW_APPS, .call = &cluster_apps_call, .in = &view_apps, .rows = "rows", .key = "name"},
    {.type = VIEW_FAULTS, .call = &cluster_faults_call, .in = &view_faults, .rows = "rows", .key = "name"},
};

// ---- the one he is on

static void view_ask(str key, void *in) {
    ((struct cluster_show_ask *)in)->name = key;
}

// When the reading was made, in seconds since 1970; 0 until an answer has said it. It is one reading, whatever windows are
// open on it.
static _Atomic int64_t view_at;

static void view_line(struct buf *out, const char *name, str text) {
    if (text.len > 0) {
        buf_format(out, "%-10s %.*s\n", name, CLUSTER_S(text));
    }
}

static void view_time(struct buf *out, const char *name, str rfc3339) {
    struct buf text;
    buf_init(&text, alloc_heap());
    cluster_time(rfc3339, &text);
    view_line(out, name, buf_str(&text));
    buf_drop(&text);
}

static void view_say_app(const struct cluster_app *app, struct buf *out) {
    const struct cluster_state state = cluster_state_of(app);
    buf_format(out, "%.*s\n\n", CLUSTER_S(app->name));
    view_line(out, "state", str_from(state.word));
    view_time(out, "since", state.since);
    struct buf why;
    buf_init(&why, alloc_heap());
    cluster_why(app, &why);
    view_line(out, state.fault ? "why" : "said", buf_str(&why));
    buf_drop(&why);
    const str commit = cluster_commit(app);
    view_line(out, "commit", commit);
    if (!str_eq(commit, app->wanted)) {
        view_line(out, "should be", app->wanted);
    }
    // In step, an app may be at a newer commit than the last one that changed anything of it.
    if (!str_eq(commit, app->deployed)) {
        view_line(out, "changed by", app->deployed);
    }
    view_time(out, "put there", app->deployed_at);
    buf_format(out, "%-10s %.*s, %.*s, %.*s\n", "from", CLUSTER_S(app->repo), CLUSTER_S(app->path), CLUSTER_S(app->branch));
    buf_format(out, "%-10s %.*s, %.*s\n", "Argo CD", CLUSTER_S(app->sync), CLUSTER_S(app->health));
    if (!str_eq(app->put, STR("Succeeded"))) {
        view_line(out, "last put", app->put);
        view_time(out, "ended", app->put_at);
    }
    for (size_t i = 0; i < app->differs.len; i++) {
        view_line(out, i == 0 ? "differs" : "", app->differs.items[i]);
    }
}

static void view_say(str key, const void *answer, struct buf *out) {
    const struct cluster_show_answer *said = answer;
    struct date_moment at;
    if (date_rfc3339_parse(said->at, &at)) {
        atomic_store(&view_at, at.unix);
    }
    if (said->app != nullptr) {
        view_say_app(said->app, out);
    } else if (said->pods.len == 0) {
        buf_format(out, "%.*s isn't in the last reading\n", CLUSTER_S(key));
    }
    for (size_t i = 0; i < said->pods.len; i++) {
        const struct cluster_pod *pod = &said->pods.items[i];
        buf_format(out, "%spod %.*s/%.*s\n", out->len > 0 ? "\n" : "", CLUSTER_S(pod->namespace), CLUSTER_S(pod->name));
        view_line(out, "state", pod->what);
        view_time(out, "since", pod->since);
        view_line(out, "why", pod->says);
    }
}

// The bottom line's: how old all of this is, as nothing makes it newer by itself.
static void view_remark(void *ctx, struct buf *out) {
    (void)ctx;
    const int64_t at = atomic_load(&view_at);
    if (at == 0) {
        return;
    }
    struct date_moment m = {.unix = at};
    m.offset = platform_utc_offset(at);
    date_format(out, m, "the cluster as it was 2006-01-02 15:04");
    const int64_t minutes = (platform_unix_ms() / 1000 - at) / 60;
    if (minutes >= 48 * 60) {
        buf_format(out, ", %lld days ago", (long long)(minutes / (24 * 60)));
    } else if (minutes >= 120) {
        buf_format(out, ", %lld hours ago", (long long)(minutes / 60));
    } else {
        buf_format(out, ", %lld min ago", (long long)(minutes > 0 ? minutes : 0));
    }
    buf_put(out, STR(": read by hand, ix asks it nothing"));
}

// ---- its window

static int view_command(void *ctx, const str *words, size_t count, struct buf *out, struct buf *err_out) {
    return cluster_command(ctx, words, count, out, err_out);
}

static bool view_changes(str command) {
    return str_eq(command, STR("take"));
}

struct vk_service cluster_view_service(const struct lang_line *line) {
    return (struct vk_service){.name = "cluster",
                               .line = line,
                               .types = view_types,
                               .type_count = CLUSTER_COUNT(view_types),
                               .calls = view_calls,
                               .call_count = CLUSTER_COUNT(view_calls),
                               .show = &cluster_show_call,
                               .ask = view_ask,
                               .say = view_say,
                               .command = view_command,
                               .changes = view_changes,
                               .remark = view_remark,
                               .ctx = (void *)line};
}

enum status cluster_view_run(const struct lang_line *line, struct error *err) {
    const struct vk_service service = cluster_view_service(line);
    return vk_service_run(&service, err);
}
