#include "../lib/assert.h"
#include "../lib/queue.h"
#include "../raft.h"
#include "../tracing.h"
#include "configuration.h"
#include "err.h"
#include "log.h"
#include "membership.h"
#include "progress.h"
#include "replication.h"
#include "request.h"

int raft_apply(struct raft *r,
	       struct raft_apply *req,
	       const struct raft_buffer bufs[],
	       const unsigned n,
	       raft_apply_cb cb)
{
	raft_index start;
	raft_index index;
	const struct sm *entry_sm;
	int rv;

	tracef("raft_apply n %u", n);

	dqlite_assert(r != NULL);
	dqlite_assert(bufs != NULL);
	dqlite_assert(n > 0);

	if (r->state != RAFT_LEADER || r->transfer != NULL) {
		rv = RAFT_NOTLEADER;
		ErrMsgFromCode(r->errmsg, rv);
		tracef("raft_apply not leader");
		goto err;
	}

	/* Index of the first entry being appended. */
	start = logLastIndex(r->log) + 1;
	tracef("%u commands starting at %" PRIu64, n, start);
	req->type = RAFT_COMMAND;
	req->index = start;
	req->cb = cb;

	sm_init(&req->sm, request_invariant, NULL, request_states, "apply-request",
		REQUEST_START);
	queue_insert_tail(&r->leader_state.requests, &req->queue);

	/* Append the new entries to the log. */
	index = start;
	for (unsigned i = 0; i < n; i++) {
		rv = logAppend(r->log, r->current_term, RAFT_COMMAND, bufs[i], true, NULL);
		if (rv != 0) {
			goto err_after_request_start;
		}
		entry_sm = log_get_entry_sm(r->log, r->current_term, index);
		dqlite_assert(entry_sm != NULL);
		sm_relate(&req->sm, entry_sm);
		index++;
	}

	rv = replicationTrigger(r, start);
	if (rv != 0) {
		goto err_after_request_start;
	}

	return 0;

err_after_request_start:
	logDiscard(r->log, index);
	queue_remove(&req->queue);
	sm_fail(&req->sm, REQUEST_FAILED, rv);
err:
	dqlite_assert(rv != 0);
	return rv;
}

static struct request *getRequest(const struct raft *r, const raft_index index)
{
	queue *head;
	struct request *req;

	if (r->state != RAFT_LEADER) {
		return NULL;
	}
	QUEUE_FOREACH(head, &r->leader_state.requests)
	{
		req = QUEUE_DATA(head, struct request, queue);
		if (req->index == index) {
			return req;
		}
	}
	return NULL;
}

int raft_barrier(struct raft *r, struct raft_barrier *req, raft_barrier_cb cb)
{
	struct raft_buffer buf;
	int rv = RAFT_OK;

	if (r->state != RAFT_LEADER || r->transfer != NULL) {
		return RAFT_NOTLEADER;
	}

	/* Index of the barrier entry being appended. */
	req->type = RAFT_BARRIER;
	req->index = logLastIndex(r->log);
	req->cb = cb;

	/* Is the last entry an unreplicated barrier itself?
	 * If so, it is possible to merge the requests together
	 * and avoid another roundtrip. */
	struct request *existing_req = getRequest(r, req->index);
	if (existing_req != NULL && existing_req->type == RAFT_BARRIER) {
		struct raft_barrier *existing_barrier =
		    (struct raft_barrier *)existing_req;
		req->next = existing_barrier->next;
		existing_barrier->next = req;
		return RAFT_OK;
	}

	req->index++;
	req->next = NULL;

	buf.len = 8;
	buf.base = raft_malloc(buf.len);
	if (buf.base == NULL) {
		return RAFT_NOMEM;
	}
	memset(buf.base, 0, buf.len);

	tracef("barrier starting at %" PRIu64, req->index);
	rv = logAppend(r->log, r->current_term, RAFT_BARRIER, buf, true, NULL);
	if (rv != 0) {
		goto err_after_buf_alloc;
	}

	queue_insert_tail(&r->leader_state.requests, &req->queue);

	rv = replicationTrigger(r, req->index);
	if (rv != 0) {
		goto err_after_log_append;
	}

	return RAFT_OK;

err_after_log_append:
	logDiscard(r->log, req->index);
	queue_remove(&req->queue);
err_after_buf_alloc:
	raft_free(buf.base);

	return rv;
}

static int clientChangeConfiguration(
    struct raft *r,
    struct raft_change *req,
    const struct raft_configuration *configuration)
{
	raft_index index;
	raft_term term = r->current_term;
	int rv;

	(void)req;

	/* Index of the entry being appended. */
	index = logLastIndex(r->log) + 1;

	/* Encode the new configuration and append it to the log. */
	rv = logAppendConfiguration(r->log, term, configuration);
	if (rv != 0) {
		goto err;
	}

	if (configuration->n != r->configuration.n) {
		rv = progressRebuildArray(r, configuration);
		if (rv != 0) {
			goto err;
		}
	}

	/* Update the current configuration if we've created a new object. */
	if (configuration != &r->configuration) {
		raft_configuration_close(&r->configuration);
		r->configuration = *configuration;
	}

	/* Start writing the new log entry to disk and send it to the followers.
	 */
	rv = replicationTrigger(r, index);
	if (rv != 0) {
		/* TODO: restore the old next/match indexes and configuration.
		 */
		goto err_after_log_append;
	}

	r->configuration_uncommitted_index = index;

	return 0;

err_after_log_append:
	logTruncate(r->log, index);

err:
	dqlite_assert(rv != 0);
	return rv;
}

int raft_add(struct raft *r,
	     struct raft_change *req,
	     raft_id id,
	     const char *address,
	     raft_change_cb cb)
{
	struct raft_configuration configuration;
	int rv;

	rv = membershipCanChangeConfiguration(r);
	if (rv != 0) {
		return rv;
	}

	tracef("add server: id %" PRIu64 ", address %s", id, address);

	/* Make a copy of the current configuration, and add the new server to
	 * it. */
	rv = configurationCopy(&r->configuration, &configuration);
	if (rv != 0) {
		goto err;
	}

	rv = raft_configuration_add(&configuration, id, address, RAFT_SPARE);
	if (rv != 0) {
		goto err_after_configuration_copy;
	}

	req->cb = cb;

	rv = clientChangeConfiguration(r, req, &configuration);
	if (rv != 0) {
		goto err_after_configuration_copy;
	}

	dqlite_assert(r->leader_state.change == NULL);
	r->leader_state.change = req;

	return 0;

err_after_configuration_copy:
	raft_configuration_close(&configuration);
err:
	dqlite_assert(rv != 0);
	return rv;
}

int raft_assign(struct raft *r,
		struct raft_change *req,
		raft_id id,
		int role,
		raft_change_cb cb)
{
	const struct raft_server *server;
	unsigned server_index;
	raft_index last_index;
	int rv;

	tracef("raft_assign to id:%" PRIu64 " the role:%d", id, role);
	if (role != RAFT_STANDBY && role != RAFT_VOTER && role != RAFT_SPARE) {
		rv = RAFT_BADROLE;
		ErrMsgFromCode(r->errmsg, rv);
		return rv;
	}

	rv = membershipCanChangeConfiguration(r);
	if (rv != 0) {
		return rv;
	}

	server = configurationGet(&r->configuration, id);
	if (server == NULL) {
		rv = RAFT_NOTFOUND;
		ErrMsgPrintf(r->errmsg, "no server has ID %" PRIu64, id);
		goto err;
	}

	/* Check if we have already the desired role. */
	if (server->role == role) {
		const char *name;
		rv = RAFT_BADROLE;
		switch (role) {
			case RAFT_VOTER:
				name = "voter";
				break;
			case RAFT_STANDBY:
				name = "stand-by";
				break;
			case RAFT_SPARE:
				name = "spare";
				break;
			default:
				name = NULL;
				dqlite_assert(0);
				break;
		}
		ErrMsgPrintf(r->errmsg, "server is already %s", name);
		goto err;
	}

	server_index = configurationIndexOf(&r->configuration, id);
	dqlite_assert(server_index < r->configuration.n);

	last_index = logLastIndex(r->log);

	req->cb = cb;

	dqlite_assert(r->leader_state.change == NULL);
	r->leader_state.change = req;

	/* If we are not promoting to the voter role or if the log of this
	 * server is already up-to-date, we can submit the configuration change
	 * immediately. */
	if (role != RAFT_VOTER ||
	    progressMatchIndex(r, server_index) == last_index) {
		int old_role = r->configuration.servers[server_index].role;
		r->configuration.servers[server_index].role = role;
		/* No-op unless the new role is spare. */
		replicationNotifyDemoted(r, id);

		rv = clientChangeConfiguration(r, req, &r->configuration);
		if (rv != 0) {
			tracef("clientChangeConfiguration failed %d", rv);
			r->configuration.servers[server_index].role = old_role;
			replicationForgetDemoted(r, server_index);
			return rv;
		}

		return 0;
	}

	r->leader_state.promotee_id = server->id;

	/* Initialize the first catch-up round. */
	r->leader_state.round_number = 1;
	r->leader_state.round_index = last_index;
	r->leader_state.round_start = r->io->time(r->io);

	/* Immediately initiate an AppendEntries request. */
	rv = replicationProgress(r, server_index);
	if (rv != 0 && rv != RAFT_NOCONNECTION) {
		/* This error is not fatal. */
		tracef("failed to send append entries to server %" PRIu64 ": %s (%d)",
		       server->id, raft_strerror(rv), rv);
	}

	return 0;

err:
	dqlite_assert(rv != 0);
	return rv;
}

int raft_remove(struct raft *r,
		struct raft_change *req,
		raft_id id,
		raft_change_cb cb)
{
	const struct raft_server *server;
	struct raft_configuration configuration;
	int rv;

	rv = membershipCanChangeConfiguration(r);
	if (rv != 0) {
		return rv;
	}

	server = configurationGet(&r->configuration, id);
	if (server == NULL) {
		rv = RAFT_BADID;
		goto err;
	}

	tracef("remove server: id %" PRIu64, id);

	/* Make a copy of the current configuration, and remove the given server
	 * from it. */
	rv = configurationCopy(&r->configuration, &configuration);
	if (rv != 0) {
		goto err;
	}

	rv = configurationRemove(&configuration, id);
	if (rv != 0) {
		goto err_after_configuration_copy;
	}

	req->cb = cb;

	rv = clientChangeConfiguration(r, req, &configuration);
	if (rv != 0) {
		goto err_after_configuration_copy;
	}

	dqlite_assert(r->leader_state.change == NULL);
	r->leader_state.change = req;

	return 0;

err_after_configuration_copy:
	raft_configuration_close(&configuration);

err:
	dqlite_assert(rv != 0);
	return rv;
}

/* Find a suitable voting follower. */
static raft_id clientSelectTransferee(struct raft *r)
{
	const struct raft_server *transferee = NULL;
	unsigned i;

	for (i = 0; i < r->configuration.n; i++) {
		const struct raft_server *server = &r->configuration.servers[i];
		if (server->id == r->id || server->role != RAFT_VOTER) {
			continue;
		}
		transferee = server;
		if (progressIsUpToDate(r, i)) {
			break;
		}
	}

	if (transferee != NULL) {
		return transferee->id;
	}

	return 0;
}

int raft_transfer(struct raft *r,
		  struct raft_transfer *req,
		  raft_id id,
		  raft_transfer_cb cb)
{
	const struct raft_server *server;
	unsigned i;
	int rv;

	tracef("transfer to %" PRIu64, id);
	if (r->state != RAFT_LEADER || r->transfer != NULL) {
		tracef("transfer error - state:%d", r->state);
		rv = RAFT_NOTLEADER;
		ErrMsgFromCode(r->errmsg, rv);
		goto err;
	}

	if (id == 0) {
		id = clientSelectTransferee(r);
		if (id == 0) {
			rv = RAFT_NOTFOUND;
			ErrMsgPrintf(r->errmsg,
				     "there's no other voting server");
			goto err;
		}
	}

	server = configurationGet(&r->configuration, id);
	if (server == NULL || server->id == r->id ||
	    server->role != RAFT_VOTER) {
		rv = RAFT_BADID;
		ErrMsgFromCode(r->errmsg, rv);
		goto err;
	}

	/* If this follower is up-to-date, we can send it the TimeoutNow message
	 * right away. */
	i = configurationIndexOf(&r->configuration, server->id);
	dqlite_assert(i < r->configuration.n);

	membershipLeadershipTransferInit(r, req, id, cb);

	if (progressPersistedIsUpToDate(r, i)) {
		rv = membershipLeadershipTransferStart(r);
		if (rv != 0) {
			r->transfer = NULL;
			goto err;
		}
	}

	return 0;

err:
	dqlite_assert(rv != 0);
	return rv;
}

