// What the home cluster runs, in a tab: each of Argo CD's applications with its state, since when, and the commit it is
// at, and apart from them what is out of step or failed, with the cluster's own words why.
//
// ix asks the cluster nothing and the cluster doesn't reach ix (kb absorbed-systems-during-genesis): it shows the last
// reading somebody made outside ix and gave it by hand (`cluster take <file>`, tools/read-cluster.sh), and says how old
// that is. It changes nothing in the cluster.
//
// In ix's two halves (kb ix-backend-canopus): the view and the command, on any PC, ask by named calls over the line that
// ix/ix's main gives; the reading is in a database on the PCs that hold the backend's (cluster_database.h).
#ifndef CLUSTER_H
#define CLUSTER_H

#include <base.h>
#include <language/line.h>

// The line every call of this ix is asked over: ix/ix's main, once, before any app starts.
void cluster_line_set(struct lang_line line);

// The program: args are its arguments, after its name. None: the view.
int cluster_run(const str *args, size_t count);

// The view in the terminal of the calling thread, until it is closed: a tab's, or a page's in a browser (ix/web-view).
STATUS enum status cluster_view_run(const struct lang_line *line, struct error *err);

#endif
