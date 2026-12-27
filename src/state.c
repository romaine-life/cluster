// What is said of an application, a pod and a time (state.h).
#include "state.h"

#include "cluster/types.inc"

#include <base/dates.h>
#include <platform/system.h>

// Argo CD keeps how the last put went, also once the commit that failed was taken back and all is in step again: then it
// counts no more.
static bool state_put_failed(const struct cluster_app *app) {
    return !str_eq(app->sync, STR("Synced")) && (str_eq(app->put, STR("Failed")) || str_eq(app->put, STR("Error")));
}

struct cluster_state cluster_state_of(const struct cluster_app *app) {
    const str health = app->health, sync = app->sync;
    if (str_eq(health, STR("Degraded"))) {
        return (struct cluster_state){"failing", app->health_since, true};
    }
    if (str_eq(health, STR("Missing"))) {
        return (struct cluster_state){"missing", app->health_since, true};
    }
    if (state_put_failed(app)) {
        return (struct cluster_state){"not put there", app->put_at, true};
    }
    if (str_eq(sync, STR("OutOfSync"))) {
        return (struct cluster_state){"out of step", app->differs_since, true};
    }
    if (!str_eq(sync, STR("Synced"))) {
        return (struct cluster_state){"not compared", STR(""), true};
    }
    if (str_eq(health, STR("Healthy"))) {
        return (struct cluster_state){"runs", app->health_since, false};
    }
    if (str_eq(health, STR("Progressing"))) {
        return (struct cluster_state){"starts", app->health_since, false};
    }
    if (str_eq(health, STR("Suspended"))) {
        return (struct cluster_state){"held", app->health_since, false};
    }
    return (struct cluster_state){"unknown", app->health_since, true};
}

str cluster_commit(const struct cluster_app *app) {
    return str_eq(app->sync, STR("Synced")) || app->deployed.len == 0 ? app->wanted : app->deployed;
}

str cluster_short(str commit) {
    return str_slice(commit, 0, 7);
}

// A text's first line, on this one.
static void state_put_line(struct buf *out, const char *before, str text) {
    const str line = str_slice(text, 0, str_find(text, STR("\n")));
    if (line.len > 0) {
        buf_format(out, "%s%s%.*s", out->len > 0 ? "; " : "", before, CLUSTER_S(line));
    }
}

void cluster_why(const struct cluster_app *app, struct buf *out) {
    struct buf why;
    buf_init(&why, alloc_heap());
    if (state_put_failed(app) || str_eq(app->put, STR("Running"))) {
        state_put_line(&why, "", app->put_says);
    }
    for (size_t i = 0; i < app->conditions.len; i++) {
        state_put_line(&why, "", app->conditions.items[i]);
    }
    if (app->differs.len == 1) {
        state_put_line(&why, "not as the commit has it: ", app->differs.items[0]);
    } else if (app->differs.len > 1) {
        buf_format(&why, "%s%zu objects aren't as the commit has them", why.len > 0 ? "; " : "", app->differs.len);
    }
    buf_put(out, buf_str(&why));
    buf_drop(&why);
}

void cluster_time(str rfc3339, struct buf *out) {
    struct date_moment m;
    if (!date_rfc3339_parse(rfc3339, &m)) {
        buf_put(out, rfc3339);
        return;
    }
    m.offset = platform_utc_offset(m.unix);
    date_format(out, m, "2006-01-02 15:04");
}
