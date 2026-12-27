// The command and the view, on the PC they are typed on.
#ifndef CLUSTER_SCREEN_H
#define CLUSTER_SCREEN_H

#include <view_kit_service.h>

#include "cluster.h"
#include "cluster/calls.h"

// Runs a command (`take <file>`) over line, and puts what it prints in out and err_out; its exit code.
int cluster_command(const struct lang_line *line, const str *words, size_t count, struct buf *out, struct buf *err_out);

struct vk_service cluster_view_service(const struct lang_line *line);

#endif
