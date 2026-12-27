#include <cluster/calls.h>
#include <cluster/records.h>
#include <language/test_backend.h>
#include <platform/file.h>
#include <platform/system.h>
#include <serve.h>
#include <test_harness.h>
#include <view_kit_test.h>
#include <web_view.h>

#include "../src/screen.h"
static const char made_up[] = {
#embed "made-up.json"
, 0};
static struct lang_line line;
static struct buf said;
static struct vk_view *look(void *of) { return vk_service_view_look(*(struct vk_service_view **)of); }
static void keep(const char *what, str text) {
    buf_format(&said, "\n==== %s\n", what);
    for (size_t n = 0; text.len > 0; n++) {
        const size_t end = str_find(text, STR("\n"));
        const str l = str_slice(text, 0, end);
        text = end < text.len ? str_slice(text, end + 1, SIZE_MAX) : STR("");
        if (n < 16 || text.len == 0) { buf_put(&said, l); buf_put_byte(&said, '\n'); }
    }
}
static void page_run(void *ctx, str address) {
    (void)ctx, (void)address;
    struct error err;
    if (cluster_view_run(&line, &err) != status_ok) { keep("the page's view failed", error_text(&err)); }
}
static void answer(void *v, struct serve_request *req) { if (!web_view_answer(v, req)) { web_view_page(v, req, 200); } }
TEST(look) {
    struct error err;
    buf_init(&said, alloc_heap());
    platform_saves_dir_for_test();
    struct lang_alone alone = {};
    struct house_host *host = lang_alone_start(&alone, &cluster_records_tables);
    CHECK(cluster_records_declare(host, &err) == status_ok);
    line = lang_line_here(host);
    const struct vk_service service = cluster_view_service(&line);
    struct vk_test t;
    vk_test_init(&t);
    struct vk_service_view *v = vk_service_view_new(&service, STR("out/look.save"), vk_test_woken, &t);
    t.look = look, t.of = &v;
    (void)vk_test_comes(&t, "nobody has given");
    keep("no reading", buf_str(&t.screen));
    CHECK(platform_dir_create_all(STR("out"), &err) == status_ok);
    CHECK(platform_file_write(STR("out/made-up.json"), str_from(made_up), &err) == status_ok);
    struct buf out, wrong;
    buf_init(&out, alloc_heap()), buf_init(&wrong, alloc_heap());
    const str words[] = {STR("take"), STR("out/made-up.json")};
    (void)cluster_command(&line, words, 2, &out, &wrong);
    keep("take", buf_str(&out)), keep("take's err", buf_str(&wrong));
    EXPECT(vk_test_comes(&t, "Argo CD"));
    keep("the reading came by itself", buf_str(&t.screen));
    vk_test_press(&t, tui_key_down, 0);
    vk_test_press(&t, tui_key_down, 0);
    (void)vk_test_comes(&t, "277df7fa1fed508fd010414310a98e39ac4af0d4");
    keep("the third app", buf_str(&t.screen));
    vk_test_type(&t, "t");
    vk_test_draw(&t);
    keep("types", buf_str(&t.screen));
    vk_test_press(&t, tui_key_down, 0);
    vk_test_press(&t, tui_key_enter, 0);
    (void)vk_test_comes(&t, "exit code 6");
    keep("faults", buf_str(&t.screen));
    vk_service_view_free(v);

    const struct web_view_kind kind = {.host = STR(""), .name = STR("cluster"), .run = page_run};
    struct web_view_panes *panes;
    struct decl_door_open door;
    struct serve_server s;
    CHECK(web_view_new(&(struct web_view_options){.kinds = &kind, .kind_count = 1}, &panes, &err) == status_ok);
    CHECK(serve_test_door(&door, &err) == status_ok && serve_start(&s, &door, &(struct serve_options){.max_body = web_view_input_max}, answer, panes, &err) == status_ok);
    struct platform_stream c;
    const str ask = STR("GET /-/pane?at=/&cols=150&lines=24 HTTP/1.1\r\nHost: h\r\nSec-Fetch-Site: same-origin\r\n\r\n");
    CHECK(platform_tcp_connect(s.port, &c, &err) == status_ok && platform_stream_write_all(c, ask, &err) == status_ok);
    buf_clear(&out);
    char bytes[4096];
    for (int quiet = 0; quiet < 2;) {
        size_t n = 0;
        enum platform_stream_failure why;
        (void)platform_stream_read_within(c, bytes, sizeof bytes, 1000, &n, &why, &err);
        buf_put(&out, (str){bytes, n});
        quiet = n == 0 ? quiet + 1 : 0;
    }
    keep("the page's stream", out.len > 5000 ? str_slice(buf_str(&out), out.len - 5000, 5000) : buf_str(&out));
    CHECK(web_view_let_go(panes, 2000));
    platform_stream_close(&c);
    serve_stop(&s);
    web_view_free(panes);
    line = (struct lang_line){};
    vk_test_drop(&t);
    buf_drop(&out), buf_drop(&wrong);
    lang_alone_end(&alone);
    lang_test_end(nullptr);
    (void)platform_stdout_write(buf_str(&said), &err);
    buf_drop(&said);
    EXPECT(false); // so that its words are shown
}
