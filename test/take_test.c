// A reading of the cluster that is refused leaves the one there is as it was, and since when an application is out of step
// outlives the next reading.
#include <cluster/calls.h>
#include <cluster/records.h>
#include <cluster_database.h>
#include <language/test_backend.h>
#include <platform/file.h>
#include <test_harness.h>

#include "../src/screen.h"

#define FILE_AT "out/take-test.json"
#define APP(name, sync) "{\"name\":\"" name "\",\"sync\":\"" sync "\",\"health\":\"Healthy\",\"deployed\":\"abcdef0123\"}"
#define READING(at, apps) "{\"at\":\"" at "\",\"apps\":[" apps "]}"

static struct lang_line line;

static int take(const char *text) {
    struct error err;
    EXPECT(platform_file_write(STR(FILE_AT), str_from(text), &err) == status_ok);
    struct buf out, err_out;
    buf_init(&out, alloc_heap());
    buf_init(&err_out, alloc_heap());
    const str words[] = {STR("take"), STR(FILE_AT)};
    const int code = cluster_command(&line, words, 2, &out, &err_out);
    buf_drop(&out);
    buf_drop(&err_out);
    return code;
}

static void has(size_t count, const char *state, const char *since) {
    struct alloc_arena arena;
    alloc_arena_init(&arena, alloc_heap());
    struct cluster_apps_answer said;
    struct cluster_show_answer whole;
    struct error err;
    CHECK(cluster_apps(&line, &arena.allocator, &(struct cluster_apps_ask){}, &said, &err) == status_ok);
    CHECK(said.rows.len == count);
    EXPECT(str_eq(said.rows.items[0].state, str_from(state)));
    CHECK(cluster_show(&line, &arena.allocator, &(struct cluster_show_ask){.name = said.rows.items[0].name}, &whole, &err) == status_ok);
    CHECK(whole.app != nullptr);
    EXPECT(str_eq(whole.app->differs_since, str_from(since)));
    alloc_arena_finish(&arena);
}

TEST(a_refused_reading_leaves_the_last_one) {
    struct error err;
    CHECK(platform_dir_create_all(STR("out"), &err) == status_ok);
    struct lang_alone alone = {};
    struct house_host *host = lang_alone_start(&alone, &cluster_records_tables);
    CHECK(cluster_records_declare(host, &err) == status_ok);
    line = lang_line_here(host);

    EXPECT(take(READING("2026-12-27T10:00:00Z", APP("a", "OutOfSync") "," APP("b", "Synced"))) == 0);
    has(2, "out of step", "2026-12-27T10:00:00Z");
    EXPECT(take(READING("2026-12-27T11:00:00Z", APP("a", "OutOfSync") "," APP("b", "Synced"))) == 0);
    has(2, "out of step", "2026-12-27T10:00:00Z");

    EXPECT(take(READING("2026-12-27T12:00:00Z", "")) != 0);                       // nothing in it
    EXPECT(take("{\"at\":\"2026-12-27T12:00:00Z\",\"apps\":[" APP("a", "Synced")) != 0); // cut short
    EXPECT(take(READING("2026-12-27T10:30:00Z", APP("a", "Synced"))) != 0);       // an older one
    EXPECT(take(READING("2999-01-01T00:00:00Z", APP("a", "Synced"))) != 0);       // none would be newer after it
    has(2, "out of step", "2026-12-27T10:00:00Z");

    EXPECT(take(READING("2026-12-27T12:00:00Z", APP("a", "Synced"))) == 0);
    has(1, "runs", "");
    line = (struct lang_line){};
    lang_alone_end(&alone);
    lang_test_end(nullptr);
}
