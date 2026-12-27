// cluster's calls, answered where its database is (gen/cluster/calls.proto).
#include <base/dates.h>

#include "cluster/records.h"
#include "state.h"

STATUS static enum status answer_reading(struct house_node *node, struct allocator *a, struct cluster_reading *out,
                                         struct error *err) {
    uint64_t version = 0;
    if (cluster_reading_get_on(node, a, STR(CLUSTER_KEY), out, &version, err) != status_ok) {
        return status_failed;
    }
    if (version == 0) {
        error_set(err, "ix asks the cluster nothing, and nobody has given it a reading of it yet: cluster take <file>");
        return status_failed;
    }
    return status_ok;
}

static str answer_time(struct allocator *a, str rfc3339) {
    struct buf text;
    buf_init(&text, a);
    cluster_time(rfc3339, &text);
    return buf_str(&text);
}

static str answer_pod_name(struct allocator *a, const struct cluster_pod *pod) {
    return alloc_str_format(a, "%.*s/%.*s", CLUSTER_S(pod->namespace), CLUSTER_S(pod->name));
}

enum status cluster_apps_on(struct house_node *node, struct allocator *a, const struct cluster_apps_ask *in,
                            struct cluster_apps_answer *out, struct error *err) {
    (void)in;
    struct cluster_reading r;
    if (answer_reading(node, a, &r, err) != status_ok) {
        return status_failed;
    }
    for (size_t i = 0; i < r.apps.len; i++) {
        const struct cluster_app *app = &r.apps.items[i];
        const struct cluster_state state = cluster_state_of(app);
        *(struct cluster_app_row *)lang_list_push(a, &cluster_app_row_desc, &out->rows) =
            (struct cluster_app_row){.name = app->name,
                                     .state = str_from(state.word),
                                     .since = answer_time(a, state.since),
                                     .commit = cluster_short(cluster_commit(app)),
                                     .repo = app->repo};
    }
    return status_ok;
}

enum status cluster_faults_on(struct house_node *node, struct allocator *a, const struct cluster_faults_ask *in,
                              struct cluster_faults_answer *out, struct error *err) {
    (void)in;
    struct cluster_reading r;
    if (answer_reading(node, a, &r, err) != status_ok) {
        return status_failed;
    }
    for (size_t i = 0; i < r.apps.len; i++) {
        const struct cluster_state state = cluster_state_of(&r.apps.items[i]);
        if (state.fault) {
            struct buf why;
            buf_init(&why, a);
            cluster_why(&r.apps.items[i], &why);
            for (size_t k = 0; k < r.pods.len && why.len == 0; k++) { // Argo CD says that it fails and not why: a pod does
                if (str_eq(r.pods.items[k].namespace, r.apps.items[i].namespace)) {
                    buf_format(&why, "pod %.*s: %.*s", CLUSTER_S(r.pods.items[k].name), CLUSTER_S(r.pods.items[k].what));
                }
            }
            *(struct cluster_fault_row *)lang_list_push(a, &cluster_fault_row_desc, &out->rows) =
                (struct cluster_fault_row){.name = r.apps.items[i].name,
                                           .state = str_from(state.word),
                                           .since = answer_time(a, state.since),
                                           .why = buf_str(&why)};
        }
    }
    for (size_t i = 0; i < r.pods.len; i++) {
        const struct cluster_pod *pod = &r.pods.items[i];
        *(struct cluster_fault_row *)lang_list_push(a, &cluster_fault_row_desc, &out->rows) =
            (struct cluster_fault_row){.name = answer_pod_name(a, pod),
                                       .state = pod->what,
                                       .since = answer_time(a, pod->since),
                                       .why = str_slice(pod->says, 0, str_find(pod->says, STR("\n")))};
    }
    return status_ok;
}

enum status cluster_show_on(struct house_node *node, struct allocator *a, const struct cluster_show_ask *in,
                            struct cluster_show_answer *out, struct error *err) {
    struct cluster_reading r;
    if (answer_reading(node, a, &r, err) != status_ok) {
        return status_failed;
    }
    out->at = r.at;
    for (size_t i = 0; i < r.apps.len && out->app == nullptr; i++) {
        if (str_eq(r.apps.items[i].name, in->name)) {
            struct cluster_app *app = lang_new(a, &cluster_app_desc);
            *app = r.apps.items[i];
            out->app = app;
        }
    }
    for (size_t i = 0; i < r.pods.len; i++) {
        const struct cluster_pod *pod = &r.pods.items[i];
        if (out->app != nullptr ? str_eq(pod->namespace, out->app->namespace) : str_eq(answer_pod_name(a, pod), in->name)) {
            *(struct cluster_pod *)lang_list_push(a, &cluster_pod_desc, &out->pods) = *pod;
        }
    }
    return status_ok;
}

enum status cluster_take_on(struct house_node *node, struct lang_writing *w, struct allocator *a,
                            const struct cluster_take_ask *in, struct cluster_take_answer *out, struct error *err) {
    struct date_moment at, had_at;
    if (in->reading == nullptr || in->reading->apps.len == 0 || !date_rfc3339_parse(in->reading->at, &at)) {
        error_set(err, "it isn't a reading of the cluster: it has no application in it, or no time");
        return status_failed;
    }
    struct cluster_reading had, now = *in->reading;
    uint64_t version = 0;
    if (cluster_reading_get_on(node, a, STR(CLUSTER_KEY), &had, &version, err) != status_ok) {
        return status_failed;
    }
    if (version != 0 && date_rfc3339_parse(had.at, &had_at) && at.unix <= had_at.unix) {
        error_set(err, "ix has the reading of %.*s, and this one is no newer: nothing was changed", CLUSTER_S(had.at));
        return status_failed;
    }
    // Argo CD doesn't keep since when an application is out of step, so it is since the first reading that found it so.
    for (size_t i = 0; i < now.apps.len; i++) {
        struct cluster_app *app = &now.apps.items[i];
        const bool differs = str_eq(app->sync, STR("OutOfSync"));
        app->differs_since = differs ? now.at : STR("");
        for (size_t k = 0; differs && version != 0 && k < had.apps.len; k++) {
            if (str_eq(had.apps.items[k].name, app->name) && had.apps.items[k].differs_since.len > 0) {
                app->differs_since = had.apps.items[k].differs_since;
            }
        }
        out->faults += cluster_state_of(app).fault ? 1 : 0;
    }
    out->apps = now.apps.len;
    out->faults += now.pods.len;
    return cluster_reading_put_in(w, STR(CLUSTER_KEY), &now, &version, err);
}
