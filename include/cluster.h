// Reads the home cluster's Argo CD Applications, which say what the cluster runs from each repo, so
// a delivery can wait for the cluster to run a change (AGENT-234). cluster_watch_init_argo reads
// them through Argo CD's own API on AKS; cluster_watch_init lists and watches them on the home
// cluster only while something wants the cluster, and passes on only the changes a delivery reads.
// Answers are read with decl; calls go through netclient.
#ifndef CLUSTER_H
#define CLUSTER_H

#include "base.h"
#include "decl.h"
#include "netclient.h"
#include "platform/thread.h"

// The cluster's API as a home PC reaches it: through the home Gateway, whose certificate it trusts
// (nelsong6/home-cluster, k8s/pc-access). A test sets a watch's url to its own server.
#define CLUSTER_API_URL "https://cluster.home.romaine.life"

// Argo CD on AKS, whose API reads apps for the token auth.romaine.life signs for this PC
// (infra-bootstrap k8s/argocd/values.yaml). Apps there, auth's server among them, are none of the
// home cluster's (AGT-64).
#define CLUSTER_AKS_URL "https://argocd.romaine.life"

// One repo an app is built from: "owner/name", and the commit the app last synced from it.
#define CLUSTER_SOURCE(X)                                                                                              \
    X(string, repo, "repo")                                                                                            \
    X(string, revision, "revision")
DECL_RECORD(cluster_source, CLUSTER_SOURCE);

// What a delivery reads of one Argo CD Application:
// - sources: the repos it is built from, each with the commit it last synced from that repo;
// - sync: Synced, OutOfSync or Unknown;
// - health: Healthy, Progressing, Degraded, Missing, Suspended or Unknown, and why where Argo CD says;
// - operation: its last sync's phase (Running, Succeeded, Failed, Error), the commit it synced and
//   what it said;
// - errors: its error conditions' messages (a manifest that won't render, say);
// - images: its images, or none when Argo CD gave no list, which reads apart from an empty list
//   when two looks at an app are compared;
// - refresh: its argocd.argoproj.io/refresh annotation, a refresh asked of Argo CD and not yet
//   done ("" for none), which Argo CD drops in the same write that records the refresh;
// - reconciled: when Argo CD last compared it with Git (status.reconciledAt). Argo CD rewrites it
//   on every comparison, so two looks that differ only here are the same to a delivery.
#define CLUSTER_APP(X)                                                                                                 \
    X(string, name, "name")                                                                                            \
    X(list(record(cluster_source)), sources, "sources")                                                                \
    X(string, sync, "sync")                                                                                            \
    X(string, health, "health")                                                                                        \
    X(string, health_message, "health_message")                                                                        \
    X(string, operation, "operation")                                                                                  \
    X(string, operation_revision, "operation_revision")                                                                \
    X(string, operation_message, "operation_message")                                                                  \
    X(list(string), errors, "errors")                                                                                  \
    X(opt(list(string)), images, "images")                                                                             \
    X(string, refresh, "refresh")                                                                                      \
    X(string, reconciled, "reconciled")
DECL_RECORD(cluster_app, CLUSTER_APP);

// The annotation that asks Argo CD to read an app's Git again (its UI's Refresh), and the value
// that asks for an ordinary refresh.
#define CLUSTER_REFRESH_KEY "argocd.argoproj.io/refresh"
#define CLUSTER_REFRESH_NORMAL "normal"

// The commit the app last synced from repo, "" when it isn't built from it.
str cluster_app_revision(const struct cluster_app *a, str repo);
// Whether the app is built from repo.
bool cluster_app_from(const struct cluster_app *a, str repo);
// The tag of the app's image named image ("host/owner/name"), "" when it runs none.
str cluster_app_tag(const struct cluster_app *a, str image);
// A copy of from into to, which owns nothing yet.
void cluster_app_copy(struct cluster_app *to, const struct cluster_app *from);
void cluster_app_drop(struct cluster_app *a);

// Apps, by name.
struct cluster_apps {
    struct allocator *a;
    struct cluster_app *items;
    size_t len;
    size_t cap;
};

void cluster_apps_drop(struct cluster_apps *apps);

// What a watch calls. token appends the bearer token the cluster takes from this PC, given the
// cancel that ends the call it is for. wanted says whether anything waits on the cluster, read
// after each watch ends and when woken. listed is called after each list, every app being as the
// cluster says; changed for an app whose state a delivery reads changed, or that came or went.
// Each is given ctx.
struct cluster_hooks {
    enum status (*token)(void *ctx, struct netclient_cancel *cancel, struct buf *token, struct error *err);
    bool (*wanted)(void *ctx);
    void (*listed)(void *ctx);
    void (*changed)(void *ctx, const struct cluster_app *a);
    void *ctx;
};

// Why there are no apps to give.
enum cluster_unread : uint8_t {
    cluster_unread_not,       // nothing has been read since watching began
    cluster_unread_aks_not,   // nothing has been read from AKS since watching began
    cluster_unread_cant_read, // the last read failed
};

// Keeps the cluster's Applications as Argo CD reports them, by one list and then a watch, for as
// long as something wants them. Nothing is asked of the cluster otherwise. cluster_watch_run blocks
// on one thread while others call cluster_watch_apps and cluster_watch_wake. url and http may be
// changed before it runs: http is a client of its own at first, one attempt per call, the run's
// retry_run trying again (a replacement isn't freed by the watch).
struct cluster_watch {
    bool argo;
    struct buf url;
    struct cluster_hooks hooks;
    struct netclient_client *http;
    struct netclient_client *own_http;
    // How long an Argo CD stream stays open before it is started again.
    uint64_t watch_for_ms;

    struct platform_mutex wake_lock;
    bool pending;                      // a wake that came while nothing waited, kept for the next wait
    struct netclient_cancel *waiter;   // what the wait in progress waits on

    struct platform_mutex state_lock;
    struct cluster_apps apps;
    bool read;
    bool failed;
    struct error last;
};

// A watch of the home cluster that has read nothing yet.
void cluster_watch_init(struct cluster_watch *w, const struct cluster_hooks *hooks);
// A watch of Argo CD's apps on AKS, read through Argo CD's own API, that has read nothing yet.
void cluster_watch_init_argo(struct cluster_watch *w, const struct cluster_hooks *hooks);
void cluster_watch_drop(struct cluster_watch *w);

// Says something may now want the cluster.
void cluster_watch_wake(struct cluster_watch *w);
// Every Application as last read, by name, appended to out (which the caller drops); or why there
// is none to give, in *why and err: "strip-owner hasn't read the cluster's Argo CD apps yet",
// "strip-owner hasn't read AKS's Argo CD apps yet", or "strip-owner can't read <where>'s Argo CD
// apps: <why>".
STATUS enum status cluster_watch_apps(struct cluster_watch *w, struct cluster_apps *out, enum cluster_unread *why,
                                      struct error *err);
// Lists and watches while something wants the cluster, until run ends. A failure is tried again
// (ix/retry, 1 s doubling to 30 s) for 10 minutes; then it gives up, says why through
// cluster_watch_apps, and waits for a wake.
void cluster_watch_run(struct cluster_watch *w, struct netclient_cancel *run);

// Asks Argo CD on the home cluster to refresh the app named app, signed in with token, which is
// strip-owner's own (OpenBao's for audience argo-refresh), not the watch's: the cluster lets it
// set the refresh annotation and nothing else (nelsong6/home-cluster k8s/pc-access/refresh.yaml,
// ORD-1091). *asked is false, and nothing is sent, for a watch of AKS or an app the watch hasn't
// read. Once asked, the app as the cluster answered is the watch's, passed on as a change, and
// before gets when Argo CD had last compared it, which the refresh's own comparison changes.
STATUS enum status cluster_watch_refresh(struct cluster_watch *w, struct netclient_cancel *cancel, str token, str app,
                                         bool *asked, struct buf *before, struct error *err);
// The home cluster's events about the app named app, oldest first, one "reason: message" a line,
// appended to out, read with the watch's own token.
STATUS enum status cluster_watch_events(struct cluster_watch *w, struct netclient_cancel *cancel, str app,
                                        struct buf *out, struct error *err);

#endif
