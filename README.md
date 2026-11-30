# cluster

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
require forgejo.romaine.life/romaine-life/cluster v0.1.0
```

```go
import "forgejo.romaine.life/romaine-life/cluster"

watch := cluster.NewWatch(token, wanted, listed, changed)
```

## Testing

`go test ./...`, against `httptest` servers; no cluster is reached.

## Shipping

A library: the `release-module` topic in
[pipeline-templates](https://forgejo.romaine.life/romaine-life/pipeline-templates)' `fleet.json`
tags each merge that changes the code, and every fleet repository whose `go.mod` requires it
gets a take-up. Forgejo pushes it to its public GitHub copy, which `proxy.golang.org` serves to
builds outside CI.
