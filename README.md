# cluster

What the home cluster runs, in a tab of ix (ORD-1107): each application of Argo CD's with its state, since when, the commit it is at and its repo;
and apart from them the faults, applications that are out of step, failing or weren't put there, and pods that failed or don't run as they should,
with the cluster's own words why. It changes nothing there: no sync, no restart, no delete.

```
cluster               the view
cluster take <file>   a reading of the cluster in place of the last one
```

## Where it has it from

**ix asks the cluster nothing, and nothing in the cluster reaches ix** (kb `absorbed-systems-during-genesis`; ix.md 4.6: newer data from outside comes by a
step of its own, by hand, never on a schedule). Somebody outside ix reads it with `tools/read-cluster.sh` on upstairspc, over the way in that every
session outside has already, and gives ix the file. So the view is as old as the last reading, and its bottom line always says how old. Without one it says that.

- **One record** (`gen/cluster/records.proto`), some 20 kB, put whole, in a database of the backend's: every PC shows the same. A reading that is no newer
  than the one there is, or has no application in it, is refused and changes nothing. Before it are none kept.
- **No secret is in it:** the script lets out names, states, commits, times and the reasons for a fault, no pod's settings.
- **Since when an application is out of step** Argo CD doesn't keep: it is since the first reading in a row that found it so.
- **Its commit** is the one it should be at while it is in step, else the one last put there. In step, `changed by` is the last commit that changed anything of it.
- **A last put that failed** is a fault while the application isn't in step. In step it only stands beside the list (`last put`); a job of
  that put which failed is among the faults as its pod.
- An application made of several sources shows its first. The house has none.
- A pod's fault is shown with the applications of its namespace; two applications share one in `forgejo` and `roadmap`.

**The database stays, once both big PCs have run a build with it.** Its first shape is on the log that all of ix's databases share, and a release that
doesn't have it can stand still there: then ix takes no change to any database. So never revert the commit in ix/ix that brought it. To be rid of the tab
take out the app alone (its line in `apps`; in `src/main.c` its rows in `apps[]` and `record_roles[]` and its `IX_RUN_ARGS_COUNT`).

## In a browser

`cluster_view_run` draws in whatever terminal its thread has, so it is a line in the table of whoever serves pages (ix/web-view's `web_view_kind`), and
the page is the tab. There it only looks: no command is offered. No page serves it yet.

## Before 2026-12-27

This repository held the library that watched Argo CD for ix's pull-request tools. ix has taken no part of it since 2026-12-20; it is in the history up to `bdd3425`.

genesis builds it and runs its test: `genesis part ix/cluster:<branch>`.
