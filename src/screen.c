// `cluster`, the view, and `cluster take <file>`, a reading made outside ix (tools/read-cluster.sh) given to it.
#include "screen.h"

#include <base/dates.h>
#include <buildinfo.h>
#include <platform/core.h>
#include <platform/file.h>
#include <platform/tty.h>

#include "cluster/calls.inc"
#include "state.h"

#define SCREEN_USAGE                                                                                             \
    "usage: cluster               what the home cluster runs, and what failed there\n"                           \
    "       cluster take <file>   the reading of it that ix's tools/read-cluster.sh made, in place of the last\n"

STATUS static enum status screen_take(const struct lang_line *line, struct allocator *a, str path,
                                      struct cluster_take_answer *said, struct error *err) {
    struct buf text;
    buf_init(&text, a);
    struct cluster_reading *reading = lang_new(a, &cluster_reading_desc);
    struct date_moment at;
    if (platform_file_read(path, &text, err) != status_ok ||
        lang_json_decode(a, &cluster_reading_desc, buf_str(&text), reading, nullptr, 0, err) != status_ok) {
        return status_failed;
    }
    if (date_rfc3339_parse(reading->at, &at) && at.unix > platform_unix_ms() / 1000 + 300) { // no later one would be newer
        error_set(err, "it says it was made at %.*s, which is still to come", CLUSTER_S(reading->at));
        return status_failed;
    }
    return cluster_take(line, a, &(struct cluster_take_ask){.reading = reading}, said, nullptr, err);
}

int cluster_command(const struct lang_line *line, const str *words, size_t count, struct buf *out, struct buf *err_out) {
    if (count != 2 || !str_eq(words[0], STR("take"))) {
        buf_put(err_out, STR(SCREEN_USAGE));
        return 2;
    }
    struct alloc_arena arena;
    alloc_arena_init(&arena, alloc_heap());
    struct cluster_take_answer said;
    struct error err;
    const bool taken = screen_take(line, &arena.allocator, words[1], &said, &err) == status_ok;
    if (taken) {
        buf_format(out, "%llu applications, %llu faults\n", (unsigned long long)said.apps, (unsigned long long)said.faults);
    } else {
        buf_format(err_out, "cluster take: %.*s\n", CLUSTER_S(error_text(&err)));
    }
    alloc_arena_finish(&arena);
    return taken ? 0 : 1;
}

// ---- the program

STATUS static enum status screen_no_line(void *ctx, str ask, struct retry_stop *stop, struct buf *answer, struct error *err) {
    (void)ctx;
    (void)ask;
    (void)stop;
    (void)answer;
    error_set(err, "this ix has no line to it");
    return status_failed;
}

static struct lang_line screen_line = {.carrier = {.carry = screen_no_line}};

void cluster_line_set(struct lang_line line) {
    screen_line = line;
}

int cluster_run(const str *args, size_t count) {
    struct buf out, err_out;
    buf_init(&out, alloc_heap());
    buf_init(&err_out, alloc_heap());
    int code = 0;
    struct error err;
    if (count == 0) {
        if (cluster_view_run(&screen_line, &err) != status_ok) {
            buf_format(&err_out, "cluster: %.*s\n", CLUSTER_S(error_text(&err)));
            code = 1;
        }
    } else if (!buildinfo_answer_version(args, count, &out)) {
        code = cluster_command(&screen_line, args, count, &out, &err_out);
    }
    struct error ignored;
    (void)platform_stdout_write(buf_str(&out), &ignored);
    (void)platform_stderr_write(buf_str(&err_out), &ignored);
    buf_drop(&err_out);
    buf_drop(&out);
    return code;
}
