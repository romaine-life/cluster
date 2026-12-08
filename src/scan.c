// Go's bufio.Scanner splitting lines, over a body as it arrives, and Go's strings.TrimSpace.
#include <string.h>

#include "internal.h"

void cluster_lines_init(struct cluster_lines *l, cluster_read_fn *read, void *ctx, size_t max) {
    *l = (struct cluster_lines){.read = read, .ctx = ctx, .max = max};
    buf_init(&l->buf, alloc_heap());
}

void cluster_lines_drop(struct cluster_lines *l) {
    buf_drop(&l->buf);
}

static str drop_cr(str line) {
    if (line.len > 0 && line.ptr[line.len - 1] == '\r') {
        line.len--;
    }
    return line;
}

bool cluster_lines_next(struct cluster_lines *l, str *line) {
    enum { chunk = 32 << 10 };
    for (;;) {
        str pending = str_slice(buf_str(&l->buf), l->start, l->buf.len - l->start);
        size_t i = str_find(pending, STR("\n"));
        if (i < pending.len) {
            *line = drop_cr(str_slice(pending, 0, i));
            l->start += i + 1;
            return true;
        }
        if (l->done) {
            if (pending.len == 0) {
                return false;
            }
            *line = drop_cr(pending);
            l->start = l->buf.len;
            return true;
        }
        // Go's buffer is full once the line has max bytes with no line feed among them.
        if (pending.len >= l->max) {
            error_set(&l->err, "%s", CLUSTER_TOO_LONG);
            l->failed = true;
            buf_clear(&l->buf);
            l->start = 0;
            l->done = true;
            return false;
        }
        if (l->start > 0) {
            memmove(&l->buf.ptr[0], &l->buf.ptr[l->start], pending.len);
            l->buf.len = pending.len;
            l->start = 0;
        }
        size_t want = l->max - l->buf.len;
        if (want > chunk) {
            want = chunk;
        }
        buf_reserve(&l->buf, want);
        size_t got = 0;
        if (l->read(l->ctx, &l->buf.ptr[l->buf.len], want, &got, &l->err) != status_ok) {
            l->failed = true;
            l->done = true;
        } else if (got == 0) {
            l->done = true;
        } else {
            l->buf.len += got;
        }
    }
}

// ---- Go's strings.TrimSpace

// Go's unicode.IsSpace (Rust's char::is_whitespace: the same list).
static bool is_space(uint32_t c) {
    return (c >= 0x09 && c <= 0x0d) || c == 0x20 || c == 0x85 || c == 0xa0 || c == 0x1680 ||
           (c >= 0x2000 && c <= 0x200a) || c == 0x2028 || c == 0x2029 || c == 0x202f || c == 0x205f || c == 0x3000;
}

// The character s starts with and its length, or false when s starts with no UTF-8.
static bool first_char(str s, uint32_t *c, size_t *n) {
    if (s.len == 0) {
        return false;
    }
    unsigned char b = (unsigned char)s.ptr[0];
    size_t len;
    uint32_t cp, least;
    if (b < 0x80) {
        *c = b;
        *n = 1;
        return true;
    }
    if (b >= 0xc2 && b <= 0xdf) {
        len = 2, cp = b & 0x1fU, least = 0x80;
    } else if (b >= 0xe0 && b <= 0xef) {
        len = 3, cp = b & 0x0fU, least = 0x800;
    } else if (b >= 0xf0 && b <= 0xf4) {
        len = 4, cp = b & 0x07U, least = 0x10000;
    } else {
        return false;
    }
    if (s.len < len) {
        return false;
    }
    for (size_t i = 1; i < len; i++) {
        unsigned char x = (unsigned char)s.ptr[i];
        if ((x & 0xc0U) != 0x80) {
            return false;
        }
        cp = (cp << 6) | (x & 0x3fU);
    }
    if (cp < least || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
        return false;
    }
    *c = cp;
    *n = len;
    return true;
}

// The character s ends with and its length, or false when s ends with no UTF-8.
static bool last_char(str s, uint32_t *c, size_t *n) {
    for (size_t len = 1; len <= 4 && len <= s.len; len++) {
        size_t k;
        if (first_char(str_slice(s, s.len - len, len), c, &k) && k == len) {
            *n = len;
            return true;
        }
    }
    return false;
}

str cluster_trim_space(str s) {
    uint32_t c;
    size_t n;
    while (first_char(s, &c, &n) && is_space(c)) {
        s = str_slice(s, n, s.len - n);
    }
    while (last_char(s, &c, &n) && is_space(c)) {
        s.len -= n;
    }
    return s;
}
