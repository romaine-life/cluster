// An app: what a delivery reads of an Argo CD Application, and how it is read from one.
#include "internal.h"

// Where the repos the cluster builds from live.
#define FORGE_HOST "forgejo.romaine.life"

DECL_DESCRIBE(cluster_source, CLUSTER_SOURCE);
DECL_DESCRIBE(cluster_app, CLUSTER_APP);

// What Argo CD and the cluster's API send: every field may be missing, as Go read them.
DECL_DESCRIBE(cluster_metadata, CLUSTER_METADATA, .defaulted = true);
DECL_DESCRIBE(cluster_repo_url, CLUSTER_REPO_URL, .defaulted = true);
DECL_DESCRIBE(cluster_spec, CLUSTER_SPEC, .defaulted = true);
DECL_DESCRIBE(cluster_sync_status, CLUSTER_SYNC_STATUS, .defaulted = true);
DECL_DESCRIBE(cluster_health, CLUSTER_HEALTH, .defaulted = true);
DECL_DESCRIBE(cluster_sync_result, CLUSTER_SYNC_RESULT, .defaulted = true);
DECL_DESCRIBE(cluster_operation_state, CLUSTER_OPERATION_STATE, .defaulted = true);
DECL_DESCRIBE(cluster_condition, CLUSTER_CONDITION, .defaulted = true);
DECL_DESCRIBE(cluster_summary, CLUSTER_SUMMARY, .defaulted = true);
DECL_DESCRIBE(cluster_status, CLUSTER_STATUS, .defaulted = true);
DECL_DESCRIBE(cluster_application, CLUSTER_APPLICATION, .defaulted = true);
DECL_DESCRIBE(cluster_list_metadata, CLUSTER_LIST_METADATA, .defaulted = true);
DECL_DESCRIBE(cluster_list, CLUSTER_LIST, .defaulted = true);
DECL_DESCRIBE(cluster_event, CLUSTER_EVENT, .defaulted = true);
DECL_DESCRIBE(cluster_error_status, CLUSTER_ERROR_STATUS, .defaulted = true);
DECL_DESCRIBE(cluster_argo_result, CLUSTER_ARGO_RESULT, .defaulted = true);
DECL_DESCRIBE(cluster_argo_error, CLUSTER_ARGO_ERROR, .defaulted = true);
DECL_DESCRIBE(cluster_argo_event, CLUSTER_ARGO_EVENT, .defaulted = true);
DECL_DESCRIBE(cluster_kube_event, CLUSTER_KUBE_EVENT, .defaulted = true);
DECL_DESCRIBE(cluster_kube_events, CLUSTER_KUBE_EVENTS, .defaulted = true);

static void put_copy(struct buf *to, str from) {
    buf_init(to, alloc_heap());
    buf_put(to, from);
}

static void push_string(struct buf *to) {
    buf_init(to, alloc_heap());
}

str cluster_app_revision(const struct cluster_app *a, str repo) {
    for (size_t i = 0; i < a->sources.len; i++) {
        if (str_eq(buf_str(&a->sources.items[i].repo), repo)) {
            return buf_str(&a->sources.items[i].revision);
        }
    }
    return STR("");
}

bool cluster_app_from(const struct cluster_app *a, str repo) {
    for (size_t i = 0; i < a->sources.len; i++) {
        if (str_eq(buf_str(&a->sources.items[i].repo), repo)) {
            return true;
        }
    }
    return false;
}

str cluster_app_tag(const struct cluster_app *a, str image) {
    if (!a->images.some) {
        return STR("");
    }
    for (size_t i = 0; i < a->images.value.len; i++) {
        str r = buf_str(&a->images.value.items[i]);
        r = str_slice(r, 0, str_find(r, STR("@")));
        // Go cuts at the first colon.
        size_t colon = str_find(r, STR(":"));
        if (colon < r.len && str_eq(str_slice(r, 0, colon), image)) {
            return str_slice(r, colon + 1, r.len - colon - 1);
        }
    }
    return STR("");
}

// Appends a copy of each string of list from to list to.
#define COPY_STRINGS(to, from)                                                                                         \
    for (size_t i_ = 0; i_ < (from).len; i_++) {                                                                       \
        put_copy(DECL_PUSH((to), alloc_heap()), buf_str(&(from).items[i_]));                                           \
    }

void cluster_app_copy(struct cluster_app *to, const struct cluster_app *from) {
    *to = (struct cluster_app){0};
    put_copy(&to->name, buf_str(&from->name));
    for (size_t i = 0; i < from->sources.len; i++) {
        struct cluster_source *s = DECL_PUSH(to->sources, alloc_heap());
        put_copy(&s->repo, buf_str(&from->sources.items[i].repo));
        put_copy(&s->revision, buf_str(&from->sources.items[i].revision));
    }
    put_copy(&to->sync, buf_str(&from->sync));
    put_copy(&to->health, buf_str(&from->health));
    put_copy(&to->health_message, buf_str(&from->health_message));
    put_copy(&to->operation, buf_str(&from->operation));
    put_copy(&to->operation_revision, buf_str(&from->operation_revision));
    put_copy(&to->operation_message, buf_str(&from->operation_message));
    COPY_STRINGS(to->errors, from->errors);
    to->images.some = from->images.some;
    COPY_STRINGS(to->images.value, from->images.value);
    put_copy(&to->refresh, buf_str(&from->refresh));
    put_copy(&to->reconciled, buf_str(&from->reconciled));
}

void cluster_app_drop(struct cluster_app *a) {
    decl_drop(&cluster_app_decl, a);
}

void cluster_apps_drop(struct cluster_apps *apps) {
    for (size_t i = 0; i < apps->len; i++) {
        cluster_app_drop(&apps->items[i]);
    }
    if (apps->items != nullptr) {
        ALLOC_DROP(apps->a, apps->items, apps->cap);
    }
    *apps = (struct cluster_apps){0};
}

static bool same_strings(const struct buf *a, size_t a_len, const struct buf *b, size_t b_len) {
    if (a_len != b_len) {
        return false;
    }
    for (size_t i = 0; i < a_len; i++) {
        if (!str_eq(buf_str(&a[i]), buf_str(&b[i]))) {
            return false;
        }
    }
    return true;
}

bool cluster_app_same(const struct cluster_app *a, const struct cluster_app *b) {
    if (a->sources.len != b->sources.len) {
        return false;
    }
    for (size_t i = 0; i < a->sources.len; i++) {
        if (!str_eq(buf_str(&a->sources.items[i].repo), buf_str(&b->sources.items[i].repo)) ||
            !str_eq(buf_str(&a->sources.items[i].revision), buf_str(&b->sources.items[i].revision))) {
            return false;
        }
    }
    return str_eq(buf_str(&a->name), buf_str(&b->name)) && str_eq(buf_str(&a->sync), buf_str(&b->sync)) &&
           str_eq(buf_str(&a->health), buf_str(&b->health)) &&
           str_eq(buf_str(&a->health_message), buf_str(&b->health_message)) &&
           str_eq(buf_str(&a->operation), buf_str(&b->operation)) &&
           str_eq(buf_str(&a->operation_revision), buf_str(&b->operation_revision)) &&
           str_eq(buf_str(&a->operation_message), buf_str(&b->operation_message)) &&
           str_eq(buf_str(&a->refresh), buf_str(&b->refresh)) &&
           same_strings(a->errors.items, a->errors.len, b->errors.items, b->errors.len) &&
           a->images.some == b->images.some &&
           same_strings(a->images.value.items, a->images.value.len, b->images.value.items, b->images.value.len);
}

bool cluster_forge_repo(str url, struct buf *out) {
    str rest;
    if (str_starts_with(url, STR("https://" FORGE_HOST "/"))) {
        rest = str_slice(url, sizeof("https://" FORGE_HOST "/") - 1, url.len);
    } else if (str_starts_with(url, STR("https://github.com/"))) {
        rest = str_slice(url, sizeof("https://github.com/") - 1, url.len);
    } else {
        return false;
    }
    if (str_ends_with(rest, STR("/"))) {
        rest.len--;
    }
    if (str_ends_with(rest, STR(".git"))) {
        rest.len -= 4;
    }
    size_t slashes = 0;
    for (size_t i = 0; i < rest.len; i++) {
        slashes += rest.ptr[i] == '/';
    }
    if (slashes != 1) {
        return false;
    }
    buf_put(out, rest);
    return true;
}

void cluster_application_app(const struct cluster_application *from, struct cluster_app *a) {
    const struct cluster_status *s = &from->status;
    *a = (struct cluster_app){0};
    put_copy(&a->name, buf_str(&from->metadata.name));
    put_copy(&a->sync, buf_str(&s->sync.status));
    put_copy(&a->health, buf_str(&s->health.status));
    put_copy(&a->health_message, buf_str(&s->health.message));
    push_string(&a->operation);
    push_string(&a->operation_revision);
    push_string(&a->operation_message);
    a->images.some = s->summary.images.some;
    COPY_STRINGS(a->images.value, s->summary.images.value);
    push_string(&a->refresh);
    for (size_t i = 0; i < from->metadata.annotations.len; i++) {
        if (str_eq(buf_str(&from->metadata.annotations.items[i].key), STR(CLUSTER_REFRESH_KEY))) {
            buf_put(&a->refresh, buf_str(&from->metadata.annotations.items[i].value));
        }
    }
    put_copy(&a->reconciled, buf_str(&s->reconciled_at));

    // One source's revision is sync.revision; several sources' are sync.revisions, in order.
    const struct buf *revisions = s->sync.revisions.items;
    size_t revision_count = s->sync.revisions.len;
    size_t url_count = from->spec.sources.len + (from->spec.source.some ? 1 : 0);
    for (size_t i = 0; i < url_count; i++) {
        str url;
        if (from->spec.source.some) {
            url = i == 0 ? buf_str(&from->spec.source.value.repo_url)
                         : buf_str(&from->spec.sources.items[i - 1].repo_url);
        } else {
            url = buf_str(&from->spec.sources.items[i].repo_url);
        }
        struct buf repo;
        buf_init(&repo, alloc_heap());
        if (!cluster_forge_repo(url, &repo)) {
            buf_drop(&repo);
            continue;
        }
        struct cluster_source *src = DECL_PUSH(a->sources, alloc_heap());
        src->repo = repo;
        str revision = STR("");
        if (from->spec.source.some) {
            if (i == 0) {
                revision = buf_str(&s->sync.revision);
            }
        } else if (i < revision_count) {
            revision = buf_str(&revisions[i]);
        }
        put_copy(&src->revision, revision);
    }

    if (s->operation_state.some) {
        const struct cluster_operation_state *op = &s->operation_state.value;
        buf_put(&a->operation, buf_str(&op->phase));
        buf_put(&a->operation_message, buf_str(&op->message));
        if (op->sync_result.some) {
            const struct cluster_sync_result *res = &op->sync_result.value;
            buf_put(&a->operation_revision, buf_str(&res->revision));
            if (res->revision.len == 0 && res->revisions.len > 0) {
                buf_put(&a->operation_revision, buf_str(&res->revisions.items[0]));
            }
        }
    }
    for (size_t i = 0; i < s->conditions.len; i++) {
        if (str_ends_with(buf_str(&s->conditions.items[i].type), STR("Error"))) {
            put_copy(DECL_PUSH(a->errors, alloc_heap()), buf_str(&s->conditions.items[i].message));
        }
    }
}

// When an event was last seen: its lastTimestamp, or the eventTime of one written by the newer API.
static str event_when(const struct cluster_kube_event *e) {
    return e->last_timestamp.len > 0 ? buf_str(&e->last_timestamp) : buf_str(&e->event_time);
}

void cluster_events_lines(struct cluster_kube_events *events, struct buf *out) {
    // Times are RFC 3339 in UTC, so they sort as text; few events, so an insertion sort.
    struct cluster_kube_event *items = events->items.items;
    for (size_t i = 1; i < events->items.len; i++) {
        for (size_t j = i; j > 0; j--) {
            if (str_compare(event_when(&items[j - 1]), event_when(&items[j])) <= 0) {
                break;
            }
            struct cluster_kube_event t = items[j];
            items[j] = items[j - 1];
            items[j - 1] = t;
        }
    }
    for (size_t i = 0; i < events->items.len; i++) {
        const struct cluster_kube_event *e = &events->items.items[i];
        buf_format(out, "%.*s: %.*s\n", (int)e->reason.len, e->reason.ptr, (int)e->message.len, e->message.ptr);
    }
}
