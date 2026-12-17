/* One row per durable transaction: the fsync-bound case.
 * Usage: sqlite_single_row DATABASE COUNT delete|wal
 * Both modes use synchronous=FULL, so every commit is durable. */
#include <sqlite3.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static sqlite3 *db;
static void check(int rc, int expected) {
    if (rc != expected) {
        fprintf(stderr, "%s (%d)\n", sqlite3_errmsg(db), rc);
        exit(1);
    }
}
static void exec(const char *s) { check(sqlite3_exec(db, s, 0, 0, 0), SQLITE_OK); }
static double now(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return t.tv_sec + t.tv_nsec / 1e9;
}
static int cmp(const void *a, const void *b) {
    double x = *(const double *)a, y = *(const double *)b;
    return (x > y) - (x < y);
}

int main(int argc, char **argv) {
    if (argc != 4) return 2;
    uint64_t n = strtoull(argv[2], 0, 10);
    if (!n) return 2;
    check(sqlite3_open(argv[1], &db), SQLITE_OK);
    if (strcmp(argv[3], "wal") == 0)
        exec("PRAGMA journal_mode=WAL");
    else if (strcmp(argv[3], "delete") == 0)
        exec("PRAGMA journal_mode=DELETE");
    else
        return 2;
    exec("PRAGMA synchronous=FULL; CREATE TABLE kv(k INTEGER PRIMARY KEY, v BLOB NOT NULL)");
    sqlite3_stmt *s;
    check(sqlite3_prepare_v2(db, "INSERT INTO kv VALUES (?,?)", -1, &s, 0), SQLITE_OK);
    double *lat = malloc(n * sizeof(double));
    double start = now();
    for (uint64_t k = 0; k < n; k++) {
        double t = now();
        unsigned char v[8];
        for (int j = 0; j < 8; j++) v[j] = (unsigned char)(k >> (8 * j));
        check(sqlite3_bind_int64(s, 1, (sqlite3_int64)k), SQLITE_OK);
        check(sqlite3_bind_blob(s, 2, v, 8, SQLITE_TRANSIENT), SQLITE_OK);
        check(sqlite3_step(s), SQLITE_DONE); /* autocommit: one durable transaction */
        check(sqlite3_reset(s), SQLITE_OK);
        lat[k] = now() - t;
    }
    double total = now() - start;
    qsort(lat, n, sizeof(double), cmp);
    printf("total_seconds=%.6f\n", total);
    printf("commits_per_second=%.0f\n", n / total);
    printf("p50_us=%.1f\n", lat[n * 50 / 100] * 1e6);
    printf("p99_us=%.1f\n", lat[n * 99 / 100 < n ? n * 99 / 100 : n - 1] * 1e6);
    sqlite3_finalize(s);
    check(sqlite3_close(db), SQLITE_OK);
    free(lat);
    return 0;
}
