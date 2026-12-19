#ifndef VFS_H_
#define VFS_H_

#include <sqlite3.h>
#include <stdbool.h>
#include <stddef.h> /* for size_t */
#include <stdint.h> /* for uint{32,64}_t */

struct vfsConfig {
	char name[256];                /* VFS/replication registration name */
	unsigned page_size;            /* Database page size */
	unsigned checkpoint_threshold; /* In outstanding WAL frames */
};

/* Initialize the given SQLite VFS interface with dqlite's custom
 * implementation. */
int VfsInit(struct sqlite3_vfs *vfs, const struct vfsConfig *config);

/* Register a function that will be called immediately before a database is
 * deleted. The callback is passed two arguments:
 *  - the data provided in this method;
 *  - the main file name of the deleted database. */
void VfsDeleteHook(struct sqlite3_vfs *vfs, void (*hook)(void *, const char*), void *data);

/* Test whether a filename is known to resolve to the named VFS database. */
bool VfsFilenameKnownToMatch(sqlite3_vfs *vfs,
			     const char *filename,
			     const char *name);

/* Remember how SQLite resolved a URI filename for an open connection. */
int VfsRememberFilename(sqlite3_vfs *vfs, const char *filename, sqlite3 *conn);

/* Release all memory associated with the given dqlite in-memory VFS
 * implementation.
 *
 * This function also automatically unregister the implementation from the
 * SQLite global registry. */
void VfsClose(struct sqlite3_vfs *vfs);

struct vfsTransaction {
	uint32_t    n_pages;      /* Number of pages in the transaction. */
	uint64_t   *page_numbers; /* Page number for each page. */
	void      **pages;        /* Content of the pages. */
};

/* Check if the last sqlite3_step() call triggered a write transaction, and
 * return its content if so. */
int VfsPoll(sqlite3 *conn, struct vfsTransaction *transaction);

/* Append the given transaction to the WAL. It might attempt a checkpoint if the
 * number of frames in the WAL exceedes the threshold */
int VfsApply(sqlite3 *conn, const struct vfsTransaction *transaction);

/* Apply a transaction not originating from a local connection. Like
 * VfsApply and database close, this must run on the libuv loop thread. */
int VfsApplyFollower(sqlite3_vfs *vfs,
		     const char *filename,
		     const struct vfsTransaction *transaction);

/* Cancel a pending transaction. */
int VfsAbort(sqlite3 *conn);

/* Performs a controlled checkpoint on conn */
int VfsCheckpoint(sqlite3 *conn);

struct vfsSnapshot {
	void **pages;
	size_t page_count;
	size_t page_size;
};

/* Acquires a snapshot from the connection conn. The snapshot will be valid until
 * VfsReleaseSnapshot is called.
 *
 * An acquired snapshot will take relevant locks on the database to make sure
 * that memory remains valid until released.
 *
 * The logic will also attempt a checkpoint before returning to reduce the
 * snapshot size.
 */
int VfsAcquireSnapshot(sqlite3 *conn, struct vfsSnapshot *snapshot);

/* Releases a snapshot taken on conn. This means both releasing the locks on the
 * database and the memory associated with the snapshot. */
int VfsReleaseSnapshot(sqlite3 *conn, struct vfsSnapshot *snapshot);

/* Restore a database snapshot. */
int VfsRestore(sqlite3 *conn, const struct vfsSnapshot *snapshot);

/* Returns the resulting size of the main file, wal file and n additional WAL
 * frames with the specified page_size. */
uint64_t VfsDatabaseSize(sqlite3 *conn, unsigned n);

/* Returns the the maximum size of the main file and wal file. */
uint64_t VfsDatabaseSizeLimit(sqlite3 *conn);

#endif /* VFS_H_ */
