#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#include "../../src/vfs.h"

#define DATABASE "benchmark.db"
#define PAGE_SIZE 4096

static void check(int rc, const char *operation)
{
	if (rc != SQLITE_OK) {
		fprintf(stderr, "%s: %s (%d)\n", operation, sqlite3_errstr(rc),
			rc);
		exit(EXIT_FAILURE);
	}
}

static sqlite3 *openDatabase(const char *vfs)
{
	sqlite3 *db = NULL;
	int rc = sqlite3_open_v2(
	    DATABASE, &db,
	    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXRESCODE,
	    vfs);
	if (rc != SQLITE_OK) {
		fprintf(stderr, "open: %s (%d)\n", sqlite3_errmsg(db), rc);
		sqlite3_close(db);
		exit(EXIT_FAILURE);
	}
	return db;
}

static void exec(sqlite3 *db, const char *sql)
{
	char *message = NULL;
	int rc = sqlite3_exec(db, sql, NULL, NULL, &message);
	if (rc != SQLITE_OK) {
		fprintf(stderr, "%s: %s (%d)\n", sql, message, rc);
		sqlite3_free(message);
		exit(EXIT_FAILURE);
	}
}

static void freeTransaction(struct vfsTransaction *tx)
{
	for (unsigned i = 0; i < tx->n_pages; i++) {
		sqlite3_free(tx->pages[i]);
	}
	sqlite3_free(tx->pages);
	sqlite3_free(tx->page_numbers);
}

static double now(void)
{
	struct timespec ts;
	if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
		perror("clock_gettime");
		exit(EXIT_FAILURE);
	}
	return (double)ts.tv_sec + (double)ts.tv_nsec / 1e9;
}

static void verifyDatabase(const char *vfs, unsigned tables)
{
	sqlite3 *db = openDatabase(vfs);
	sqlite3_stmt *stmt = NULL;
	check(sqlite3_prepare_v2(db,
				 "SELECT (SELECT count(*) FROM sqlite_schema), "
				 "count(*), sum(id) FROM t0",
				 -1, &stmt, NULL),
	      "prepare verification");
	int rc = sqlite3_step(stmt);
	if (rc != SQLITE_ROW ||
	    sqlite3_column_int64(stmt, 0) != (sqlite3_int64)tables * 4 ||
	    sqlite3_column_int(stmt, 1) != 1 ||
	    sqlite3_column_int(stmt, 2) != 1) {
		fprintf(stderr, "%s: unexpected benchmark database contents\n",
			vfs);
		exit(EXIT_FAILURE);
	}
	check(sqlite3_finalize(stmt), "finalize verification");
	check(sqlite3_close(db), "close verification");
}

static unsigned parsePositive(const char *value)
{
	char *end;
	long n = strtol(value, &end, 10);
	if (*value == '\0' || *end != '\0' || n < 1 || n > 10000) {
		fprintf(stderr, "expected an integer between 1 and 10000: %s\n",
			value);
		exit(EXIT_FAILURE);
	}
	return (unsigned)n;
}

int main(int argc, char **argv)
{
	if (argc > 3) {
		fprintf(stderr, "usage: %s [schema-tables [iterations]]\n",
			argv[0]);
		return EXIT_FAILURE;
	}
	unsigned tables = argc > 1 ? parsePositive(argv[1]) : 50;
	unsigned iterations = argc > 2 ? parsePositive(argv[2]) : 200;
	struct vfsConfig configs[3] = {
		{ .name = "bench-leader",
		  .page_size = PAGE_SIZE,
		  .checkpoint_threshold = UINT_MAX },
		{ .name = "bench-legacy",
		  .page_size = PAGE_SIZE,
		  .checkpoint_threshold = UINT_MAX },
		{ .name = "bench-follower",
		  .page_size = PAGE_SIZE,
		  .checkpoint_threshold = UINT_MAX },
	};
	sqlite3_vfs vfs[3];
	for (unsigned i = 0; i < 3; i++) {
		check(VfsInit(&vfs[i], &configs[i]), "VfsInit");
		check(sqlite3_vfs_register(&vfs[i], 0), "vfs register");
	}

	sqlite3 *leader = openDatabase(configs[0].name);
	exec(leader, "BEGIN");
	for (unsigned i = 0; i < tables; i++) {
		char sql[512];
		snprintf(
		    sql, sizeof sql,
		    "CREATE TABLE t%u(id INTEGER PRIMARY KEY, name TEXT, n "
		    "INT);"
		    "CREATE INDEX t%u_name ON t%u(name);"
		    "CREATE INDEX t%u_n ON t%u(n);"
		    "CREATE TRIGGER t%u_update AFTER UPDATE ON t%u "
		    "BEGIN UPDATE t%u SET n = NEW.n WHERE id = NEW.id; END;",
		    i, i, i, i, i, i, i, i);
		exec(leader, sql);
	}
	exec(leader, "COMMIT");
	struct vfsTransaction schema;
	check(VfsPoll(leader, &schema), "poll schema");
	check(VfsApply(leader, &schema), "apply leader schema");
	for (unsigned i = 1; i < 3; i++) {
		check(VfsApplyFollower(&vfs[i], DATABASE, &schema),
		      "apply follower schema");
		sqlite3 *db = openDatabase(configs[i].name);
		check(VfsCheckpoint(db), "checkpoint schema");
		check(sqlite3_close(db), "close follower");
	}
	freeTransaction(&schema);

	exec(leader, "INSERT INTO t0 VALUES(1, 'value', 1)");
	struct vfsTransaction tx;
	check(VfsPoll(leader, &tx), "poll transaction");
	check(VfsApply(leader, &tx), "apply leader transaction");

	double start = now();
	for (unsigned i = 0; i < iterations; i++) {
		sqlite3 *db = openDatabase(configs[1].name);
		check(VfsApply(db, &tx), "legacy apply");
		check(sqlite3_close(db), "close legacy");
	}
	double legacy = now() - start;
	start = now();
	for (unsigned i = 0; i < iterations; i++) {
		check(VfsApplyFollower(&vfs[2], DATABASE, &tx),
		      "connectionless apply");
	}
	double connectionless = now() - start;
	verifyDatabase(configs[1].name, tables);
	verifyDatabase(configs[2].name, tables);
	printf("schema tables: %u, objects: %u, applies: %u, pages/apply: %u\n",
	       tables, tables * 4, iterations, tx.n_pages);
	printf("legacy open/apply/close: %.3f ms/apply\n",
	       legacy * 1000 / iterations);
	printf("connectionless apply:    %.3f ms/apply\n",
	       connectionless * 1000 / iterations);
	printf("speedup: %.2fx (checkpoints excluded)\n",
	       legacy / connectionless);

	freeTransaction(&tx);
	check(sqlite3_close(leader), "close leader");
	for (unsigned i = 0; i < 3; i++) {
		check(sqlite3_vfs_unregister(&vfs[i]), "vfs unregister");
		VfsClose(&vfs[i]);
	}
	return EXIT_SUCCESS;
}
