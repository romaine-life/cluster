# cluster

> A library of [ordos](https://forgejo.romaine.life/ordos/ordos): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ordos/cluster`; what they need comes second.

Reads the home cluster's Argo CD Applications, which say what the cluster runs from each repo, so a
delivery can wait for the cluster to run a change
([AGENT-234](https://openproject.home.romaine.life/wp/AGENT-234)). `NewArgo` reads them through Argo
CD's own API; `NewWatch` lists and watches them only while something wants the cluster, and passes
on only the changes a delivery reads.

It was agent-tools' `cluster` package until shared packages got repositories of their own
([AGT-85](https://openproject.home.romaine.life/wp/AGT-85),
[AHT-258](https://openproject.home.romaine.life/wp/AHT-258)).

## Using it

```text
require forgejo.romaine.life/ordos/cluster v0.1.0
```

```go
import "forgejo.romaine.life/ordos/cluster"

watch := cluster.NewWatch(token, wanted, listed, changed)
```

**Rust** (`cluster`, by git tag): a Rust crate (`rust/`) beside the Go module with the same
behaviour, taken as [netclient](https://forgejo.romaine.life/ordos/netclient) is. The Go
goes when its last Go user has converted
([ATT-52](https://openproject.home.romaine.life/wp/ATT-52),
[ATT-97](https://openproject.home.romaine.life/wp/ATT-97)).

```toml
cluster = { git = "https://forgejo.romaine.life/ordos/cluster", tag = "v…" }
```

```rust
let watch = std::sync::Arc::new(cluster::Watch::new(token, wanted, listed, changed));
let run = netclient::Cancel::new();
std::thread::spawn({ let (w, r) = (watch.clone(), run.clone()); move || w.run(&r) });
let apps = watch.apps()?; // every app as last read, by name
```

| Go | Rust |
| --- | --- |
| `NewWatch(token, wanted, listed, changed)`, `NewArgo(...)` | `Watch::new(...)`, `Watch::new_argo(...)`; `token` takes a `&netclient::Cancel` |
| `w.Run(ctx)`, `w.Wake()`, `w.Apps()` | `w.run(&cancel)` (blocks), `w.wake()`, `w.apps()` |
| `ErrNotRead`, `ErrAKSNotRead`, a wrapped read failure | `AppsError::NotRead`, `AksNotRead`, `CantRead(text)` (same words) |
| `APIURL`, `AKSURL` (variables for tests), `w.HTTP` | `API_URL`, `AKS_URL`, `Watch::with_url`, `Watch::with_client` |
| `App` with `Revision`, `From`, `Tag`; `Source` | `App` with `revision`, `from`, `tag`; `Source`; `images` is an `Option`, as Go's nil list reads apart from an empty one |

Each answer is read as Go's `encoding/json` reads it, through
[gojson](https://forgejo.romaine.life/ordos/gojson), and lines are split as Go's
scanner splits them, up to its 4 MB and 16 MB limits. Calls go through netclient, one
attempt each as Go's plain client made them, the run's own pauses retrying; a run's
`Cancel` ends a call where it is, as Go's context did, and an Argo CD stream is ended
after 4 minutes by a child of it. Where Go's client had no limits, netclient bounds
connecting (30 s) and waiting for headers (60 s); a list's body fails after 60 s with
nothing arriving and a watch's after 5 minutes, past both the API's and the Gateway's own
ends. It reads no proxy from the environment, which Go's client did.

Measured against the Go side by side on 606 generated exchanges (a list then a watch, of the
cluster's API and of Argo CD's: apps with each field present, missing, null or of the wrong
type, sources single and several, Forgejo and GitHub URLs; every event kind, bookmarks,
expiries and other errors, server-sent `data:` framing, blank and damaged lines, CRLF; error
statuses with long bodies, cut-short bodies, a refused connection, a token that fails; lines
at and past the scanner's limits): every version, error, change passed on, app read and
request made is identical, three runs in a row.

## Testing

`go test ./...` and `cargo test`, against local test servers; no cluster is reached.

The side-by-side comparison is kept in the repository and runs only when `CMP_DIR` names an
empty folder: the Go writes the exchanges and its results there, then the Rust serves the
same answers to its own list and watch and prints every difference.

```text
CMP_DIR=<folder> go test -run 'TestCompare$' .
CMP_DIR=<folder> cargo test compare_with_go -- --nocapture
```

## Shipping

A library: the `release-module` topic in
[pipeline-templates](https://forgejo.romaine.life/romaine-life/pipeline-templates)' `fleet.json`
tags each merge that changes the code, and every fleet repository whose `go.mod` requires it
gets a take-up. Forgejo pushes it to its public GitHub copy, which `proxy.golang.org` serves to
builds outside CI.
