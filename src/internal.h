// What cluster's files share, and what its tests reach: the part of an Argo CD Application an app
// is read from, the answers around it, the line scanner, and a watch's steps.
#ifndef CLUSTER_INTERNAL_H
#define CLUSTER_INTERNAL_H

#include "cluster.h"

// ---- The part of an Argo CD Application that an app is read from. Every field may be missing.

#define CLUSTER_METADATA(X)                                                                                            \
    X(string, name, "name")                                                                                            \
    X(string, resource_version, "resourceVersion")                                                                     \
    X(map(string), annotations, "annotations")
DECL_RECORD(cluster_metadata, CLUSTER_METADATA);

#define CLUSTER_REPO_URL(X) X(string, repo_url, "repoURL")
DECL_RECORD(cluster_repo_url, CLUSTER_REPO_URL);

#define CLUSTER_SPEC(X)                                                                                                \
    X(opt(record(cluster_repo_url)), source, "source")                                                                 \
    X(list(record(cluster_repo_url)), sources, "sources")
DECL_RECORD(cluster_spec, CLUSTER_SPEC);

#define CLUSTER_SYNC_STATUS(X)                                                                                         \
    X(string, status, "status")                                                                                        \
    X(string, revision, "revision")                                                                                    \
    X(list(string), revisions, "revisions")
DECL_RECORD(cluster_sync_status, CLUSTER_SYNC_STATUS);

#define CLUSTER_HEALTH(X)                                                                                              \
    X(string, status, "status")                                                                                        \
    X(string, message, "message")
DECL_RECORD(cluster_health, CLUSTER_HEALTH);

#define CLUSTER_SYNC_RESULT(X)                                                                                         \
    X(string, revision, "revision")                                                                                    \
    X(list(string), revisions, "revisions")
DECL_RECORD(cluster_sync_result, CLUSTER_SYNC_RESULT);

#define CLUSTER_OPERATION_STATE(X)                                                                                     \
    X(string, phase, "phase")                                                                                          \
    X(string, message, "message")                                                                                      \
    X(opt(record(cluster_sync_result)), sync_result, "syncResult")
DECL_RECORD(cluster_operation_state, CLUSTER_OPERATION_STATE);

#define CLUSTER_CONDITION(X)                                                                                           \
    X(string, type, "type")                                                                                            \
    X(string, message, "message")
DECL_RECORD(cluster_condition, CLUSTER_CONDITION);

#define CLUSTER_SUMMARY(X) X(opt(list(string)), images, "images")
DECL_RECORD(cluster_summary, CLUSTER_SUMMARY);

#define CLUSTER_STATUS(X)                                                                                              \
    X(record(cluster_sync_status), sync, "sync")                                                                       \
    X(record(cluster_health), health, "health")                                                                        \
    X(opt(record(cluster_operation_state)), operation_state, "operationState")                                         \
    X(list(record(cluster_condition)), conditions, "conditions")                                                       \
    X(record(cluster_summary), summary, "summary")                                                                     \
    X(string, reconciled_at, "reconciledAt")
DECL_RECORD(cluster_status, CLUSTER_STATUS);

#define CLUSTER_APPLICATION(X)                                                                                         \
    X(record(cluster_metadata), metadata, "metadata")                                                                  \
    X(record(cluster_spec), spec, "spec")                                                                              \
    X(record(cluster_status), status, "status")
DECL_RECORD(cluster_application, CLUSTER_APPLICATION);

// The app a delivery reads of an Application, into a, which owns nothing yet.
void cluster_application_app(const struct cluster_application *from, struct cluster_app *a);
// "owner/name" for a Forgejo repo URL, or for a GitHub one, appended to out: an app on AKS syncs
// from the GitHub copy of the Forgejo repo of the same owner and name, whose commits are the same
// (infra-bootstrap's auth, from forgejo.romaine.life/ix/auth, AGT-64). False for any other URL.
bool cluster_forge_repo(str url, struct buf *out);
// Whether two looks at an app tell a delivery the same thing: every field, and a list's being
// given at all.
bool cluster_app_same(const struct cluster_app *a, const struct cluster_app *b);

// ---- The answers around it

#define CLUSTER_LIST_METADATA(X) X(string, resource_version, "resourceVersion")
DECL_RECORD(cluster_list_metadata, CLUSTER_LIST_METADATA);

#define CLUSTER_LIST(X)                                                                                                \
    X(record(cluster_list_metadata), metadata, "metadata")                                                             \
    X(list(record(cluster_application)), items, "items")
DECL_RECORD(cluster_list, CLUSTER_LIST);

// A watch's event: its type, and its object read only once the type is known.
#define CLUSTER_EVENT(X)                                                                                               \
    X(string, type, "type")                                                                                            \
    X(raw, object, "object")
DECL_RECORD(cluster_event, CLUSTER_EVENT);

#define CLUSTER_ERROR_STATUS(X)                                                                                        \
    X(i64, code, "code")                                                                                               \
    X(string, message, "message")
DECL_RECORD(cluster_error_status, CLUSTER_ERROR_STATUS);

#define CLUSTER_ARGO_RESULT(X)                                                                                         \
    X(string, type, "type")                                                                                            \
    X(record(cluster_application), application, "application")
DECL_RECORD(cluster_argo_result, CLUSTER_ARGO_RESULT);

#define CLUSTER_ARGO_ERROR(X) X(string, message, "message")
DECL_RECORD(cluster_argo_error, CLUSTER_ARGO_ERROR);

#define CLUSTER_ARGO_EVENT(X)                                                                                          \
    X(opt(record(cluster_argo_result)), result, "result")                                                              \
    X(opt(record(cluster_argo_error)), error, "error")
DECL_RECORD(cluster_argo_event, CLUSTER_ARGO_EVENT);

// The cluster's events about an object: why, what it said, and when it was last seen.
#define CLUSTER_KUBE_EVENT(X)                                                                                          \
    X(string, reason, "reason")                                                                                        \
    X(string, message, "message")                                                                                      \
    X(string, last_timestamp, "lastTimestamp")                                                                         \
    X(string, event_time, "eventTime")
DECL_RECORD(cluster_kube_event, CLUSTER_KUBE_EVENT);

#define CLUSTER_KUBE_EVENTS(X) X(list(record(cluster_kube_event)), items, "items")
DECL_RECORD(cluster_kube_events, CLUSTER_KUBE_EVENTS);

// An event list's lines, oldest first, appended to out.
void cluster_events_lines(struct cluster_kube_events *events, struct buf *out);

// ---- Lines of a body as Go's bufio.Scanner gives them

// Go's bufio.ErrTooLong.
#define CLUSTER_TOO_LONG "bufio.Scanner: token too long"

// Where the bytes come from: up to cap of them into buf, *got 0 at the end, or a failure in its
// words. A response body, or a test's text.
typedef enum status cluster_read_fn(void *ctx, char *buf, size_t cap, size_t *got, struct error *err);

// Split at line feeds with a carriage return before one dropped, a last line without one given at
// the end, and the scan failing once a line reaches max bytes. After a failed read the bytes
// already read are given as a last line, as Go's scanner gives them, and only then the failure.
struct cluster_lines {
    cluster_read_fn *read;
    void *ctx;
    size_t max;
    struct buf buf;
    size_t start;
    bool done;
    bool failed;
    struct error err;
};

void cluster_lines_init(struct cluster_lines *l, cluster_read_fn *read, void *ctx, size_t max);
void cluster_lines_drop(struct cluster_lines *l);
// The next line into *line (valid until the next call), or false at the end, after which failed
// and err say why it ended (Go's scanner.Err()).
bool cluster_lines_next(struct cluster_lines *l, str *line);

// Go's strings.TrimSpace: Unicode white space off both ends, a byte that is no UTF-8 stopping it.
str cluster_trim_space(str s);

// ---- A watch's steps

// How a step ended: the API saying the version is too old to resume from ("the watch's version
// expired"), or a failure in its words.
struct cluster_failure {
    bool expired;
    struct error err;
};

// Drops what was read: the cluster may change unseen from here on. why is the failure that ended
// the last read, or nullptr.
void cluster_watch_forget(struct cluster_watch *w, const struct error *why);
// Lists, then watches from that list until nothing wants the cluster any more. status_ok means it
// ended because nothing does; a failure that it must list again.
STATUS enum status cluster_watch_session(struct cluster_watch *w, struct netclient_cancel *run,
                                         struct cluster_failure *f);
// Reads every Application, and appends the version to watch from to version.
STATUS enum status cluster_watch_list(struct cluster_watch *w, struct netclient_cancel *run, struct buf *version,
                                      struct cluster_failure *f);
// Follows changes from version until the API ends the watch, and appends the version reached to
// reached.
STATUS enum status cluster_watch_follow(struct cluster_watch *w, struct netclient_cancel *run, str version,
                                        struct buf *reached, struct cluster_failure *f);

#endif
