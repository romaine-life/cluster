// What is said of an application, a pod and a time: the answers' half and the screen's say it alike.
#ifndef CLUSTER_STATE_H
#define CLUSTER_STATE_H

#include <base.h>

#include "cluster/types.h"

#define CLUSTER_S(s) (int)(s).len, (s).ptr
#define CLUSTER_COUNT(a) (sizeof(a) / sizeof(a)[0])
#define CLUSTER_KEY "home" // the one reading's

struct cluster_state {
    const char *word;
    str since;  // RFC 3339, or empty: the cluster doesn't say
    bool fault; // it isn't as it should be
};
struct cluster_state cluster_state_of(const struct cluster_app *app);

// The commit it runs: the one it should be at while it is in step, else the one last put there.
str cluster_commit(const struct cluster_app *app);
str cluster_short(str commit);

// Why it isn't as it should be, in one line of the cluster's own words, appended to out; nothing when it says nothing.
void cluster_why(const struct cluster_app *app, struct buf *out);

// "2026-12-24 10:09" in this PC's zone, appended to out; what isn't a time stays as it is.
void cluster_time(str rfc3339, struct buf *out);

#endif
