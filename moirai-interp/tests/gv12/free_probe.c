/*
 * GV.12 oracle (vault spec/items/GV.12.md), DT.53's probe (moirai-detune
 * archive/detune-integration-d300ea1, tests/dt53/free_probe.c) with its
 * variables renamed: an LD_PRELOAD probe for one model_node process, built
 * and loaded by moirai-interp/tests/gv12_seed_file.rs.
 *
 * It sees every heap block the process hands back to glibc, through free()
 * and through a realloc() that moves a block, and looks in the block, before
 * glibc reuses a byte of it, for the text the test wrote into the seed file.
 * A block that still holds that text when it is freed is a buffer that held
 * the seed file's text and was not wiped: one HIT line. The four quarters of
 * the text are looked for separately, so any contiguous copy of at least
 * len/4 * 2 - 1 characters is found (31 of a 64-character seed). When the
 * text is even-length lowercase hex, its decoded bytes are looked for the
 * same way (8-byte quarters of a 32-byte seed) and reported as RAW.
 *
 * Environment (read once, in the constructor; nothing else is read):
 *   GV12_PROBE_PATTERN  a file holding the text, exactly, with no newline
 *   GV12_PROBE_OUT      the report, appended to
 *
 * Report lines:
 *   LOADED text=<n> raw=<n>     the probe is armed
 *   HIT text <free|realloc> size=<usable> quarter=<i>
 *   HIT raw <free|realloc> size=<usable> quarter=<i>
 *   TICK <frees>                at the 1st, 2nd, 4th, 8th, ... inspected free
 *   EXIT frees=<n> hits=<n>     at a normal exit (process::exit included)
 *
 * The probe allocates nothing and calls nothing that allocates.
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <malloc.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void __libc_free(void *);
extern void *__libc_realloc(void *, size_t);

#define MAX_TEXT 256

static unsigned char text[MAX_TEXT];
static size_t text_len;
static unsigned char raw[MAX_TEXT / 2];
static size_t raw_len;
static int out_fd = -1;
static atomic_int armed;
static atomic_ulong frees;
static atomic_ulong hits;

static void put(const char *s) {
    if (out_fd >= 0) {
        ssize_t r = write(out_fd, s, strlen(s));
        (void)r;
    }
}

/* Unsigned decimal into buf (at least 24 bytes); returns buf. */
static char *dec(unsigned long v, char *buf) {
    char tmp[24];
    int n = 0;
    do {
        tmp[n++] = (char)('0' + v % 10);
        v /= 10;
    } while (v);
    for (int i = 0; i < n; i++) buf[i] = tmp[n - 1 - i];
    buf[n] = 0;
    return buf;
}

static int hexval(unsigned char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

__attribute__((constructor)) static void gv12_probe_init(void) {
    const char *pattern = getenv("GV12_PROBE_PATTERN");
    const char *out = getenv("GV12_PROBE_OUT");
    if (!pattern || !out) return;
    out_fd = open(out, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    int fd = open(pattern, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        put("ERROR cannot open GV12_PROBE_PATTERN\n");
        return;
    }
    ssize_t n = read(fd, text, MAX_TEXT);
    close(fd);
    if (n < 8) {
        put("ERROR the pattern is shorter than 8 bytes\n");
        return;
    }
    text_len = (size_t)n;
    raw_len = 0;
    if (text_len % 2 == 0) {
        size_t i;
        for (i = 0; i < text_len; i += 2) {
            int h = hexval(text[i]), l = hexval(text[i + 1]);
            if (h < 0 || l < 0) break;
            raw[i / 2] = (unsigned char)((h << 4) | l);
        }
        if (i == text_len) raw_len = text_len / 2;
    }
    char a[24], b[24];
    put("LOADED text=");
    put(dec(text_len, a));
    put(" raw=");
    put(dec(raw_len, b));
    put("\n");
    atomic_store(&armed, 1);
}

__attribute__((destructor)) static void gv12_probe_fini(void) {
    if (!atomic_load(&armed)) return;
    char a[24], b[24];
    put("EXIT frees=");
    put(dec(atomic_load(&frees), a));
    put(" hits=");
    put(dec(atomic_load(&hits), b));
    put("\n");
}

/* The first quarter of pat (length len) found in the block, or -1. */
static int quarter_in(const unsigned char *block, size_t size, const unsigned char *pat, size_t len) {
    size_t q = len / 4;
    if (q == 0 || size < q) return -1;
    for (int i = 0; i < 4; i++) {
        if (memmem(block, size, pat + (size_t)i * q, q)) return i;
    }
    return -1;
}

static void report(const char *kind, const char *where, size_t size, int quarter) {
    char a[24], b[24];
    atomic_fetch_add(&hits, 1);
    put("HIT ");
    put(kind);
    put(" ");
    put(where);
    put(" size=");
    put(dec(size, a));
    put(" quarter=");
    put(dec((unsigned long)quarter, b));
    put("\n");
}

/* What the block still holds: the quarter of the text found (or -1) and the
 * quarter of the decoded bytes found (or -1), and its usable size. */
struct seen {
    int text;
    int raw;
    size_t size;
};

static struct seen inspect(void *p) {
    struct seen s;
    s.size = malloc_usable_size(p);
    s.text = quarter_in((const unsigned char *)p, s.size, text, text_len);
    s.raw = raw_len >= 8 ? quarter_in((const unsigned char *)p, s.size, raw, raw_len) : -1;
    return s;
}

static void report_seen(struct seen s, const char *where) {
    if (s.text >= 0) report("text", where, s.size, s.text);
    if (s.raw >= 0) report("raw", where, s.size, s.raw);
}

void free(void *p) {
    if (p && atomic_load(&armed)) {
        unsigned long n = atomic_fetch_add(&frees, 1) + 1;
        report_seen(inspect(p), "free");
        if ((n & (n - 1)) == 0) {
            char a[24];
            put("TICK ");
            put(dec(n, a));
            put("\n");
        }
    }
    __libc_free(p);
}

void *realloc(void *p, size_t n) {
    struct seen s = {-1, -1, 0};
    if (p && atomic_load(&armed)) s = inspect(p);
    void *q = __libc_realloc(p, n);
    /* Moved, or freed by a zero size: the old block went back to glibc
     * holding what the scan before the call saw in it. A failed realloc
     * (NULL for a non-zero size) keeps the old block, which is not freed. */
    if (p && q != p && (q != NULL || n == 0)) report_seen(s, "realloc");
    return q;
}