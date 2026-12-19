# cluster

> A library of [ordos](https://forgejo.romaine.life/ix/ix): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ix/cluster`; what they need comes second.

Reads the home cluster's Argo CD Applications, which say what the cluster runs from each repo, so a
delivery can wait for the cluster to run a change
([AGENT-234](https://openproject.home.romaine.life/wp/AGENT-234)). `cluster_watch_init_argo` reads
them through Argo CD's own API on AKS; `cluster_watch_init` lists and watches them on the home
cluster only while something wants the cluster, and passes on only the changes a delivery reads.

It was agent-tools' `cluster` package until shared packages got repositories of their own
([AGT-85](https://openproject.home.romaine.life/wp/AGT-85),
[AHT-258](https://openproject.home.romaine.life/wp/AHT-258)).

## Using it

**C** (`include/cluster.h`, a component of the ix world, ORD-129, ORD-205; it replaced the Rust
crate, which is in this repository's history up to `8e31a8d`). A world component builds it in
through ix/builder, beside ix/base, ix/decl, ix/netclient and
ix/platform:

```c
#include "cluster.h"

struct cluster_watch watch;
cluster_watch_init(&watch, &(struct cluster_hooks){token, wanted, listed, changed, ctx});
struct netclient_cancel *run = netclient_cancel_new();
// on a thread of its own: cluster_watch_run(&watch, run);
struct cluster_apps apps = {0};
enum cluster_unread why;
struct error err;
if (cluster_watch_apps(&watch, &apps, &why, &err) == status_ok) { ... } // every app as last read, by name
cluster_apps_drop(&apps);
```

| Rust | C |
| --- | --- |
| `Watch::new(token, wanted, listed, changed)`, `Watch::new_argo(...)` | `cluster_watch_init(w, hooks)`, `cluster_watch_init_argo(w, hooks)`: the four as functions of one `struct cluster_hooks` with one context; `cluster_watch_drop` |
| `w.run(&cancel)` (blocks), `w.wake()`, `w.apps()` | `cluster_watch_run(w, cancel)`, `cluster_watch_wake(w)`, `cluster_watch_apps(w, &apps, &why, &err)` |
| `AppsError::NotRead`, `AksNotRead`, `CantRead(text)` | `cluster_unread_not`, `_aks_not`, `_cant_read`, with the same words in `err` |
| `API_URL`, `AKS_URL`, `Watch::with_url`, `Watch::with_client` | `CLUSTER_API_URL`, `CLUSTER_AKS_URL`, `w->url`, `w->http` |
| `App` with `revision`, `from`, `tag`; `Source` | `struct cluster_app` (a decl record) with `cluster_app_revision`, `_from`, `_tag`; `struct cluster_source`; `images` is an opt list, as none reads apart from an empty one |

Each answer is read with [decl](https://forgejo.romaine.life/ix/decl), and lines are split as
Go's scanner splits them, up to its 4 MB and 16 MB limits. Calls go through
[netclient](https://forgejo.romaine.life/ix/netclient), one attempt each. The run tries again
with [retry](https://forgejo.romaine.life/ix/retry)'s `retry_run`, pausing 1 s doubling to 30 s; after
10 minutes of failing it gives up, says why, and waits for the next wake. The run's cancel ends a call where it is, and an Argo CD stream is ended after 4
minutes by a child of it. netclient bounds connecting (30 s) and waiting for headers (60 s); a
list's body fails after 60 s with nothing arriving and a watch's after 5 minutes, past both the
API's and the Gateway's own ends. The differences from the Rust are listed on
[ORD-205](https://openproject.home.romaine.life/wp/ORD-205).

### Asking Argo CD to refresh an app

The home cluster's Argo CD reads Git only on Forgejo's push webhook, so a lost webhook leaves a
landed change undeployed until someone clicks Refresh
([ORD-1091](https://openproject.home.romaine.life/wp/ORD-1091)).
`cluster_watch_refresh(w, cancel, token, app, &asked, &before, &err)` sets the app's
`argocd.argoproj.io/refresh` annotation to `normal` with a merge patch, which is all Argo CD's own
Refresh does. It signs in with the token it is given, which is strip-owner's own (OpenBao's for
audience `argo-refresh`), not the watch's; the cluster lets that token change that annotation
and nothing else (nelsong6/home-cluster `k8s/pc-access/refresh.yaml`). It asks nothing of a
watch of AKS, whose Argo CD polls Git itself, or of an app the watch hasn't read. The app as the
cluster answers is the watch's at once, and `before` gets when Argo CD had last compared it
(`status.reconciledAt`).

An app carries `refresh`, the annotation while a refresh waits, and `reconciled`. Argo CD drops
the annotation in the same write that records the refresh's comparison, so the annotation's
going is a change a delivery reads. `reconciled` changes on every comparison and is not one.
`cluster_watch_events(w, cancel, app, &out, &err)` reads the cluster's events about an app,
oldest first, a line each, with the watch's own token, for saying why a refresh didn't help.

## Who uses it

strip-owner and pr, both in ordos. Their Rust is frozen with the rest of the Rust world (kb
`rust-world-frozen-c-born-whole`); their C will name this repository with no tag, as no component
inside ordos pins a neighbour's version (kb `world-components-no-version-pins`).

## Testing

The tests run in the build, against local test servers; no cluster is reached.
