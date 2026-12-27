#!/bin/bash
# What the home cluster runs and what failed there, read once and written to stdout as ix's `cluster take <file>` takes it
# (gen/cluster/records.proto, a Reading as JSON). It only reads. On upstairspc, by hand, outside ix:
#
#   tools/read-cluster.sh > /tmp/cluster.json        then in ix: cluster take /tmp/cluster.json
#
# Of each application and pod only the fields below leave the pipe: no pod's settings, no secret.
set -euo pipefail
at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
all=$(ssh -o BatchMode=yes cluster "sudo -n k3s kubectl get applications.argoproj.io,pods -A -o json")
printf '%s' "$all" | jq -c --arg at "$at" '
  def text: if . == null then "" else tostring | .[0:500] end;
  # A pod that ended well, or runs and is ready, is no fault. One that is only starting has no reason yet but the kubelet at work.
  def fault:
    . as $p
    | ((.status.initContainerStatuses // []) + (.status.containerStatuses // [])) as $c
    | ([.status.conditions[]? | select(.type == "Ready")][0]) as $ready
    | ([.status.conditions[]? | select(.type == "PodScheduled" and .status == "False")][0]) as $no_place
    | ([$c[] | select(.state.waiting.reason != null and (.state.waiting.reason | IN("ContainerCreating", "PodInitializing") | not))][0]) as $waits
    | ([$c[] | select((.state.terminated.exitCode // 0) != 0)][0]) as $ended
    | if .status.phase == "Failed" then
        {what: "failed", since: ($ended.state.terminated.finishedAt // $ready.lastTransitionTime),
         says: (if $ended then "\($ended.name): \($ended.state.terminated.reason), exit code \($ended.state.terminated.exitCode)" else "\(.status.reason // "") \(.status.message // "")" end)}
      elif .status.phase == "Succeeded" then empty
      elif $no_place then {what: "has no place", since: $no_place.lastTransitionTime, says: $no_place.message}
      elif $waits then
        {what: $waits.state.waiting.reason, since: $ready.lastTransitionTime, says: "\($waits.name): \($waits.state.waiting.message // "")"}
      elif $ready.status == "False" then {what: "isn'"'"'t ready", since: $ready.lastTransitionTime, says: $ready.message}
      else empty end
    | {namespace: $p.metadata.namespace, name: $p.metadata.name, what, since: (.since | text), says: (.says | text)};
  {at: $at,
   apps: [.items[] | select(.kind == "Application") | (.spec.source // .spec.sources[0]) as $from | .status as $s | ($s.history // [] | last) as $put
     | {name: .metadata.name, namespace: (.spec.destination.namespace | text),
        repo: ($from.repoURL | text | sub("^https://[^/]+/"; "") | sub("[.]git$"; "")), path: ($from.path | text), branch: ($from.targetRevision | text),
        sync: ($s.sync.status | text), health: ($s.health.status | text), health_since: ($s.health.lastTransitionTime | text),
        wanted: ($s.sync.revision // $s.sync.revisions[0] | text), deployed: ($put.revision // $put.revisions[0] | text), deployed_at: ($put.deployedAt | text),
        put: ($s.operationState.phase | text), put_at: ($s.operationState.finishedAt | text), put_says: ($s.operationState.message | text),
        conditions: [$s.conditions[]? | "\(.type): \(.message)" | text],
        differs: [$s.resources[]? | select(.status == "OutOfSync") | "\(.kind) \(.name)"]}],
   pods: [.items[] | select(.kind == "Pod") | fault]}'
