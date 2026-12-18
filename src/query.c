#include "lib/assert.h"
#include "query.h"
#include "tuple.h"

/* Return the type code of the i'th column value.
 *
 * Columns declared as DATETIME, DATE, TIMESTAMP or BOOLEAN get a dedicated
 * type code, but only when the stored value has the matching storage class.
 * SQLite's typing is dynamic, so any column can hold any kind of value: in
 * that case report the value's own storage class, as for any other column.
 *
 * TODO: find a better way to handle time types. */
static int value_type(sqlite3_stmt *stmt, int i)
{
	int type = sqlite3_column_type(stmt, i);

	if (type == SQLITE_NULL) {
		return SQLITE_NULL;
	}

	const char *column_type_name = sqlite3_column_decltype(stmt, i);
	if (column_type_name != NULL) {
		if ((strcasecmp(column_type_name, "DATETIME") == 0) ||
		    (strcasecmp(column_type_name, "DATE") == 0) ||
		    (strcasecmp(column_type_name, "TIMESTAMP") == 0)) {
			if (type == SQLITE_INTEGER) {
				type = DQLITE_UNIXTIME;
			} else if (type == SQLITE_TEXT) {
				type = DQLITE_ISO8601;
			}
		} else if (strcasecmp(column_type_name, "BOOLEAN") == 0) {
			if (type == SQLITE_INTEGER) {
				type = DQLITE_BOOLEAN;
			}
		}
	}

	dqlite_assert(type < 16);
	return type;
}

/* Append a single row to the message. */
static int encode_row(sqlite3_stmt *stmt, struct buffer *buffer, int n)
{
	struct tuple_encoder encoder;
	int rc;
	int i;

	rc = tuple_encoder__init(&encoder, (unsigned)n, TUPLE__ROW, buffer);
	if (rc != 0) {
		return SQLITE_ERROR;
	}

	/* Encode the row values */
	for (i = 0; i < n; i++) {
		/* Figure the type */
		struct value value;
		value.type = value_type(stmt, i);
		switch (value.type) {
			case SQLITE_INTEGER:
				value.integer = sqlite3_column_int64(stmt, i);
				break;
			case SQLITE_FLOAT:
				value.real = sqlite3_column_double(stmt, i);
				break;
			case SQLITE_BLOB:
				value.blob.base =
				    (char *)sqlite3_column_blob(stmt, i);
				value.blob.len =
				    (size_t)sqlite3_column_bytes(stmt, i);
				break;
			case SQLITE_NULL:
				/* TODO: allow null to be encoded with 0 bytes
				 */
				value.null = 0;
				break;
			case SQLITE_TEXT:
				value.text =
				    (text_t)sqlite3_column_text(stmt, i);
				break;
			case DQLITE_UNIXTIME:
				value.integer = sqlite3_column_int64(stmt, i);
				break;
			case DQLITE_ISO8601:
				value.text =
				    (text_t)sqlite3_column_text(stmt, i);
				if (value.text == NULL) {
					value.text = "";
				}
				break;
			case DQLITE_BOOLEAN:
				value.integer = sqlite3_column_int64(stmt, i);
				break;
			default:
				return SQLITE_ERROR;
		}

		rc = tuple_encoder__next(&encoder, &value);
		if (rc != 0) {
			return rc;
		}
	}

	return SQLITE_OK;
}

int query__batch(sqlite3_stmt *stmt, struct buffer *buffer)
{
	size_t offset = buffer__offset(buffer);
	int column_count;
	char *cursor;
	int rc;

	column_count = sqlite3_column_count(stmt);
	if (column_count < 0) {
		return SQLITE_ERROR;
	}

	/* Insert the column count */
	cursor = buffer__advance(buffer, sizeof(uint64_t));
	dqlite_assert(cursor != NULL);
	uint64_t column_count64 = (uint64_t)column_count;
	uint64__encode(&column_count64, &cursor);

	/* Insert the column names */
	for (int i = 0; i < column_count; i++) {
		const char *name = sqlite3_column_name(stmt, i);
		cursor = buffer__advance(buffer, text__sizeof(&name));
		if (cursor == NULL) {
			rc = SQLITE_NOMEM;
			goto out;
		}
		text__encode(&name, &cursor);
	}

	/* Insert the rows. */
	do {
		if (buffer__offset(buffer) >= buffer->page_size) {
			/* If we are already filled a memory page, let's break
			 * for now, we'll send more rows in a separate
			 * response. */
			rc = SQLITE_ROW;
			break;
		}
		rc = sqlite3_step(stmt);
		if (rc != SQLITE_ROW) {
			break;
		}
		rc = encode_row(stmt, buffer, column_count);
		if (rc != SQLITE_OK) {
			break;
		}

	} while (1);

out:
	if (rc != SQLITE_ROW && rc != SQLITE_DONE) {
		/* Discard partial rows, preserving the response header. */
		buffer__reset(buffer);
		buffer__advance(buffer, offset);
	}
	return rc;
}
