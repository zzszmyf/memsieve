/* C smoke test for the memsieve C ABI.
 *
 * Usage: c_smoke <scratch-ndjson-path>
 *
 * Writes a small NDJSON file, creates an engine/table, loads rows, runs a
 * query and a batch, checks stats/error handling and loops new/query/free to
 * exercise ownership rules. Exits 0 on success.
 */
#include "memsieve.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(cond)                                                            \
    do {                                                                       \
        if (!(cond)) {                                                         \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);   \
            return 1;                                                          \
        }                                                                      \
    } while (0)

static const char *TABLE_SCHEMA =
    "{\"name\":\"t\",\"columns\":["
    "{\"name\":\"id\",\"type\":\"u64\"},"
    "{\"name\":\"v\",\"type\":\"u32\"},"
    "{\"name\":\"tag\",\"type\":\"tag32\"}],"
    "\"primary_key\":[\"id\"],\"bitmap_columns\":[\"v\"]}";

int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: %s <scratch-ndjson-path>\n", argv[0]);
        return 2;
    }
    const char *ndjson_path = argv[1];

    FILE *f = fopen(ndjson_path, "w");
    CHECK(f != NULL);
    CHECK(fputs("{\"id\":1,\"v\":1,\"tag\":\"red\"}\n"
                "{\"id\":2,\"v\":2,\"tag\":\"blue\"}\n"
                "{\"id\":3,\"v\":2,\"tag\":\"red\"}\n",
                f) >= 0);
    fclose(f);

    const char *version = ms_version();
    CHECK(version != NULL && strlen(version) > 0);

    ms_engine_t *e = ms_engine_new("");
    CHECK(e != NULL);
    CHECK(ms_table_create(e, TABLE_SCHEMA) == MS_OK);
    CHECK(ms_table_create(e, TABLE_SCHEMA) == MS_ERR_TABLE_EXISTS);
    CHECK(ms_last_error_code() == MS_ERR_TABLE_EXISTS);
    CHECK(strlen(ms_last_error()) > 0);
    CHECK(ms_load_ndjson(e, "t", ndjson_path) == MS_OK);

    char *resp = ms_query_json(
        e, "{\"table\":\"t\",\"filters\":[{\"col\":\"id\",\"op\":\"eq\",\"value\":2}]}");
    CHECK(resp != NULL);
    CHECK(strstr(resp, "\"ids\":[1]") != NULL);
    ms_string_free(resp);

    const char *batch =
        "{\"ops\":["
        "{\"op\":\"upsert\",\"row\":{\"id\":4,\"v\":2,\"tag\":\"blue\"}},"
        "{\"op\":\"delete\",\"key\":1}]}";
    CHECK(ms_apply_batch(e, "t", batch) == MS_OK);

    char *stats = ms_stats_json(e);
    CHECK(stats != NULL);
    CHECK(strstr(stats, "\"table_live_rows\":{\"t\":3}") != NULL);
    CHECK(strstr(stats, "\"generation\":3") != NULL);
    ms_string_free(stats);

    /* Error paths: null args and a bad query. */
    CHECK(ms_query_json(NULL, "{}") == NULL);
    CHECK(ms_last_error_code() == MS_ERR_INVALID_ARG);
    CHECK(ms_query_json(e, "{bad") == NULL);
    CHECK(ms_last_error_code() == MS_ERR_QUERY);
    CHECK(ms_load_ndjson(e, "missing", ndjson_path) == MS_ERR_TABLE_NOT_FOUND);
    ms_string_free(NULL);

    /* Binary snapshot: save from one engine and restore into a fresh one. */
    char snap_path[1024];
    snprintf(snap_path, sizeof(snap_path), "%s.snap", ndjson_path);
    CHECK(ms_save_snapshot(e, snap_path) == MS_OK);
    CHECK(ms_save_snapshot(NULL, snap_path) == MS_ERR_INVALID_ARG);
    CHECK(ms_save_snapshot(e, "") == MS_ERR_INVALID_ARG);
    ms_engine_t *restored = ms_engine_new_from_snapshot(snap_path);
    CHECK(restored != NULL);
    char *restored_resp = ms_query_json(
        restored, "{\"table\":\"t\",\"filters\":[{\"col\":\"id\",\"op\":\"eq\",\"value\":2}]}");
    CHECK(restored_resp != NULL);
    CHECK(strstr(restored_resp, "\"ids\":[1]") != NULL);
    ms_string_free(restored_resp);
    /* Generation and batch state round-trip. */
    CHECK(ms_engine_generation(restored) == ms_engine_generation(e));
    char *restored_stats = ms_stats_json(restored);
    CHECK(restored_stats != NULL);
    CHECK(strstr(restored_stats, "\"table_live_rows\":{\"t\":3}") != NULL);
    CHECK(strstr(restored_stats, "\"generation\":3") != NULL);
    ms_string_free(restored_stats);
    CHECK(ms_apply_batch(restored, "t",
                         "{\"ops\":[{\"op\":\"delete\",\"key\":2}]}") == MS_OK);
    CHECK(ms_engine_generation(restored) == 4);
    ms_engine_free(restored);
    CHECK(ms_engine_new_from_snapshot(NULL) == NULL);
    CHECK(ms_last_error_code() == MS_ERR_INVALID_ARG);
    const char *bad_snap = "/nonexistent/memsieve/missing.snap";
    CHECK(ms_engine_new_from_snapshot(bad_snap) == NULL);
    CHECK(ms_last_error_code() == MS_ERR_IO);
    remove(snap_path);

    ms_engine_free(e);
    ms_engine_free(NULL);

    /* Ownership / repeated lifecycle loop. */
    for (int i = 0; i < 200; i++) {
        ms_engine_t *loop = ms_engine_new(TABLE_SCHEMA);
        CHECK(loop != NULL);
        CHECK(ms_apply_batch(loop, "t",
                             "{\"ops\":[{\"op\":\"upsert\",\"row\":[1,2,0]}]}") == MS_OK);
        char *r = ms_query_json(loop, "{\"table\":\"t\",\"limit\":10}");
        CHECK(r != NULL);
        ms_string_free(r);
        ms_engine_free(loop);
    }

    remove(ndjson_path);
    printf("c_smoke ok (version %s)\n", version);
    return 0;
}
