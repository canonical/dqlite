#include "../../../src/raft/progress.h"
#include "../lib/cluster.h"
#include "../../lib/runner.h"

/******************************************************************************
 *
 * Fixture
 *
 *****************************************************************************/

struct fixture
{
    FIXTURE_CLUSTER;
};

/******************************************************************************
 *
 * Helper macros
 *
 *****************************************************************************/

struct result
{
    int status;
    bool done;
};

/* Add a an empty server to the cluster and start it. */
#define GROW                                \
    {                                       \
        int rv__;                           \
        CLUSTER_GROW;                       \
        rv__ = raft_start(CLUSTER_RAFT(2)); \
        munit_assert_int(rv__, ==, 0);      \
    }

static void changeCbAssertResult(struct raft_change *req, int status)
{
    struct result *result = req->data;
    munit_assert_int(status, ==, result->status);
    result->done = true;
}

static bool changeCbHasFired(struct raft_fixture *f, void *arg)
{
    struct result *result = arg;
    (void)f;
    return result->done;
}

/* Submit an add request. */
#define ADD_SUBMIT(I, ID)                                                     \
    struct raft_change _req;                                                  \
    char _address[16];                                                        \
    struct result _result = {0, false};                                       \
    int _rv;                                                                  \
    _req.data = &_result;                                                     \
    sprintf(_address, "%d", ID);                                              \
    _rv =                                                                     \
        raft_add(CLUSTER_RAFT(I), &_req, ID, _address, changeCbAssertResult); \
    munit_assert_int(_rv, ==, 0);

#define ADD(I, ID)                                            \
    do {                                                      \
        ADD_SUBMIT(I, ID);                                    \
        CLUSTER_STEP_UNTIL(changeCbHasFired, &_result, 2000); \
    } while (0)

/* Submit an assign role request. */
#define ASSIGN_SUBMIT(I, ID, ROLE)                                             \
    struct raft_change _req;                                                   \
    struct result _result = {0, false};                                        \
    int _rv;                                                                   \
    _req.data = &_result;                                                      \
    _rv = raft_assign(CLUSTER_RAFT(I), &_req, ID, ROLE, changeCbAssertResult); \
    munit_assert_int(_rv, ==, 0);

/* Expect the request callback to fire with the given status. */
#define ASSIGN_EXPECT(STATUS) _result.status = STATUS;

/* Wait until a promote request completes. */
#define ASSIGN_WAIT CLUSTER_STEP_UNTIL(changeCbHasFired, &_result, 10000)

/* Submit a request to assign the I'th server to the given role and wait for the
 * operation to succeed. */
#define ASSIGN(I, ID, ROLE)         \
    do {                            \
        ASSIGN_SUBMIT(I, ID, ROLE); \
        ASSIGN_WAIT;                \
    } while (0)

/* Invoke raft_assign() against the I'th server and assert it the given error
 * code. */
#define ASSIGN_ERROR(I, ID, ROLE, RV, ERRMSG)                        \
    {                                                                \
        struct raft_change __req;                                    \
        int __rv;                                                    \
        __rv = raft_assign(CLUSTER_RAFT(I), &__req, ID, ROLE, NULL); \
        munit_assert_int(__rv, ==, RV);                              \
        munit_assert_string_equal(ERRMSG, CLUSTER_ERRMSG(I));        \
    }

/******************************************************************************
 *
 * Set up a cluster of 2 servers, with the first as leader.
 *
 *****************************************************************************/

static void *setUp(const MunitParameter params[], MUNIT_UNUSED void *user_data)
{
    struct fixture *f = munit_malloc(sizeof *f);
    SETUP_CLUSTER(2);
    CLUSTER_BOOTSTRAP;
    CLUSTER_START;
    CLUSTER_ELECT(0);
    return f;
}

static void tearDown(void *data)
{
    struct fixture *f = data;
    TEAR_DOWN_CLUSTER;
    free(f);
}

/******************************************************************************
 *
 * Assertions
 *
 *****************************************************************************/

/* Assert the values of the committed and uncommitted configuration indexes on
 * the raft instance with the given index. */
#define ASSERT_CONFIGURATION_INDEXES(I, COMMITTED, UNCOMMITTED)                \
    {                                                                          \
        struct raft *raft_ = CLUSTER_RAFT(I);                                  \
        munit_assert_int(raft_->configuration_committed_index, ==, COMMITTED); \
        munit_assert_int(raft_->configuration_uncommitted_index, ==,           \
                         UNCOMMITTED);                                         \
    }

/* Assert that the state of the current catch up round matches the given
 * values. */
#define ASSERT_CATCH_UP_ROUND(I, PROMOTEED_ID, NUMBER, DURATION)              \
    {                                                                         \
        struct raft *raft_ = CLUSTER_RAFT(I);                                 \
        munit_assert_int(raft_->leader_state.promotee_id, ==, PROMOTEED_ID);  \
        munit_assert_int(raft_->leader_state.round_number, ==, NUMBER);       \
        munit_assert_int(                                                     \
            raft_->io->time(raft_->io) - raft_->leader_state.round_start, >=, \
            DURATION);                                                        \
    }

/******************************************************************************
 *
 * raft_assign
 *
 *****************************************************************************/

SUITE(raft_assign)

/* Assigning the voter role to a spare server whose log is already up-to-date
 * results in the relevant configuration change to be submitted immediately. */
TEST(raft_assign, promoteUpToDate, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    struct raft *raft;
    const struct raft_server *server;
    GROW;
    ADD(0, 3);
    CLUSTER_STEP_N(3);

    ASSIGN(0, 3, RAFT_VOTER);

    /* Server 3 is being considered as voting, even though the configuration
     * change is not committed yet. */
    raft = CLUSTER_RAFT(0);
    server = &raft->configuration.servers[2];
    munit_assert_int(server->role, ==, RAFT_VOTER);

    /* The configuration change request eventually succeeds. */
    CLUSTER_STEP_UNTIL_APPLIED(0, 3, 2000);

    return MUNIT_OK;
}

static bool thirdServerHasCaughtUp(struct raft_fixture *f, void *arg)
{
    struct raft *raft = raft_fixture_get(f, 0);
    (void)arg;
    return raft->leader_state.promotee_id == 0;
}

/* Assigning the voter role to a spare server whose log is not up-to-date
 * results in catch-up rounds to start. When the server has caught up, the
 * configuration change request gets submitted. */
TEST(raft_assign, promoteCatchUp, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    struct raft *raft;
    const struct raft_server *server;
    CLUSTER_MAKE_PROGRESS;
    GROW;
    ADD(0, 3);

    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);

    /* Server 3 is not being considered as voting, since its log is behind. */
    raft = CLUSTER_RAFT(0);
    server = &raft->configuration.servers[2];
    munit_assert_int(server->role, ==, RAFT_SPARE);

    /* Advance the match index of server 3, by acknowledging the AppendEntries
     * request that the leader has sent to it. */
    CLUSTER_STEP_UNTIL_APPLIED(2, 3, 2000);

    /* Disconnect the second server, so it doesn't participate in the quorum */
    CLUSTER_SATURATE_BOTHWAYS(0, 1);

    /* Eventually the leader notices that the third server has caught. */
    CLUSTER_STEP_UNTIL(thirdServerHasCaughtUp, NULL, 2000);

    /* The leader has submitted a configuration change request, but it's
     * uncommitted. */
    ASSERT_CONFIGURATION_INDEXES(0, 4, 5);

    /* The third server notifies that it has appended the new
     * configuration. Since it's considered voting already, it counts for the
     * majority and the entry gets committed. */
    CLUSTER_STEP_UNTIL_APPLIED(0, 5, 2000);
    CLUSTER_STEP_UNTIL_APPLIED(2, 5, 2000);

    /* The promotion is completed. */
    ASSERT_CONFIGURATION_INDEXES(0, 5, 0);

    return MUNIT_OK;
}

static bool thirdServerHasCompletedFirstRound(struct raft_fixture *f, void *arg)
{
    struct raft *raft = raft_fixture_get(f, 0);
    (void)arg;
    return raft->leader_state.round_number != 1;
}

/* Assigning the voter role to a spare a server whose log is not up-to-date
 * results in catch-up rounds to start. If new entries are appended after a
 * round is started, a new round is initiated once the former one completes. */
TEST(raft_assign, promoteNewRound, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    unsigned election_timeout = CLUSTER_RAFT(0)->election_timeout;
    struct raft_apply *req = munit_malloc(sizeof *req);
    CLUSTER_MAKE_PROGRESS;
    GROW;
    ADD(0, 3);

    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);
    ASSERT_CATCH_UP_ROUND(0, 3, 1, 0);

    /* Now that the catch-up round started, submit a new entry and set a very
     * high latency on the server being promoted, so it won't deliver
     * AppendEntry results within the round duration. */
    CLUSTER_APPLY_ADD_X(0, req, 1, NULL);
    CLUSTER_STEP_UNTIL_ELAPSED(election_timeout + 100);

    // FIXME: unstable with 0xcf1f25b6
    // ASSERT_CATCH_UP_ROUND(0, 3, 1, election_timeout + 100);

    /* The leader eventually receives the AppendEntries result from the
     * promotee, acknowledging all entries except the last one. The first round
     * has completes and a new one has starts. */
    CLUSTER_STEP_UNTIL(thirdServerHasCompletedFirstRound, NULL, 2000);

    /* Eventually the server is promoted and everyone applies the entry. */
    CLUSTER_STEP_UNTIL_APPLIED(0, req->index, 5000);

    /* The promotion is eventually completed. */
    CLUSTER_STEP_UNTIL_APPLIED(0, req->index + 1, 5000);
    ASSERT_CONFIGURATION_INDEXES(0, 6, 0);

    free(req);

    return MUNIT_SKIP;
}

static bool secondServerHasNewConfiguration(struct raft_fixture *f, void *arg)
{
    struct raft *raft = raft_fixture_get(f, 1);
    (void)arg;
    return raft->configuration.servers[2].role == RAFT_VOTER;
}

/* If a follower receives an AppendEntries RPC containing a RAFT_CHANGE entry
 * which changes the role of a server, the configuration change is immediately
 * applied locally, even if the entry is not yet committed. Once the entry is
 * committed, the change becomes permanent.*/
TEST(raft_assign, changeIsImmediate, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    GROW;
    CLUSTER_MAKE_PROGRESS;
    ADD(0, 3);
    CLUSTER_STEP_UNTIL_APPLIED(1, 4, 2000);

    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);
    CLUSTER_STEP_UNTIL(secondServerHasNewConfiguration, NULL, 3000);
    ASSERT_CONFIGURATION_INDEXES(1, 4, 5);

    ASSIGN_WAIT;

    return MUNIT_OK;
}

/* Assign the stand-by role to an idle server. */
TEST(raft_assign, promoteToStandBy, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    GROW;
    ADD(0, 3);
    ASSIGN(0, 3, RAFT_STANDBY);
    return MUNIT_OK;
}

/* Trying to promote a server on a raft instance which is not the leader results
 * in an error. */
TEST(raft_assign, notLeader, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_ERROR(1, 3, RAFT_VOTER, RAFT_NOTLEADER, "server is not the leader");
    return MUNIT_OK;
}

/* Trying to change the role of a server whose ID is unknown results in an
 * error. */
TEST(raft_assign, unknownId, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_ERROR(0, 3, RAFT_VOTER, RAFT_NOTFOUND, "no server has ID 3");
    return MUNIT_OK;
}

/* Trying to promote a server to an unknown role in an. */
TEST(raft_assign, badRole, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_ERROR(0, 3, 999, RAFT_BADROLE, "server role is not valid");
    return MUNIT_OK;
}

/* Trying to assign the voter role to a server which has already it results in
 * an error. */
TEST(raft_assign, alreadyHasRole, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_ERROR(0, 1, RAFT_VOTER, RAFT_BADROLE, "server is already voter");
    return MUNIT_OK;
}

/* Trying to assign a new role to a server while a configuration change is in
 * progress results in an error. */
TEST(raft_assign, changeRequestAlreadyInProgress, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    GROW;
    ADD(0, 3);
    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);
    ASSIGN_ERROR(0, 3, RAFT_VOTER, RAFT_CANTCHANGE,
                 "a configuration change is already in progress");
    ASSIGN_WAIT;
    return MUNIT_OK;
}

/* If leadership is lost before the configuration change log entry for setting
 * the new server role is committed, the leader configuration gets rolled back
 * and the role of server being changed is reverted. */
TEST(raft_assign, leadershipLost, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    const struct raft_server *server;
    /* TODO: fix */
    return MUNIT_SKIP;
    GROW;
    ADD(0, 3);
    CLUSTER_STEP_N(2);

    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);

    /* Server 3 is being considered as voting, even though the configuration
     * change is not committed yet. */
    ASSERT_CATCH_UP_ROUND(0, 0, 0, 0);
    ASSERT_CONFIGURATION_INDEXES(0, 2, 3);
    server = configurationGet(&CLUSTER_RAFT(0)->configuration, 3);
    munit_assert_int(server->role, ==, RAFT_VOTER);

    /* Lose leadership. */
    CLUSTER_DEPOSE;

    /* A new leader gets elected */
    CLUSTER_ELECT(1);
    CLUSTER_STEP_N(5);

    /* Server 3 is not being considered voting anymore. */
    server = configurationGet(&CLUSTER_RAFT(0)->configuration, 3);
    munit_assert_int(server->role, ==, RAFT_STANDBY);

    return MUNIT_OK;
}

/* Trying to assign the voter role to an unresponsive server eventually
 * fails. */
TEST(raft_assign, promoteUnresponsive, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    CLUSTER_MAKE_PROGRESS;
    GROW;
    ADD(0, 3);

    ASSIGN_SUBMIT(0, 3, RAFT_VOTER);
    CLUSTER_KILL(2);

    ASSIGN_EXPECT(RAFT_NOCONNECTION);
    ASSIGN_WAIT;

    return MUNIT_OK;
}

/* Demote a voter node to stand-by. */
TEST(raft_assign, demoteToStandBy, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN(0, 2, RAFT_STANDBY);
    return MUNIT_OK;
}

/* The leader can be demoted to stand-by and will no longer act as leader */
TEST(raft_assign, demoteLeader, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_SUBMIT(0, 1, RAFT_STANDBY);
    munit_assert_int(CLUSTER_LEADER, ==, 0);
    ASSIGN_WAIT;
    CLUSTER_STEP_UNTIL_HAS_LEADER(5000);
    munit_assert_int(CLUSTER_LEADER, !=, 0);
    return MUNIT_OK;
}

/* The leader can be demoted to spare and will no longer act as leader */
TEST(raft_assign, demoteLeaderToSpare, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    ASSIGN_SUBMIT(0, 1, RAFT_SPARE);
    munit_assert_int(CLUSTER_LEADER, ==, 0);
    ASSIGN_WAIT;
    CLUSTER_STEP_UNTIL_HAS_LEADER(5000);
    munit_assert_int(CLUSTER_LEADER, !=, 0);
    return MUNIT_OK;
}

/* Grow the cluster to 3 voters, with pre-vote enabled as dqlite does. */
#define THREE_VOTERS                                               \
    do {                                                           \
        unsigned i_;                                               \
        GROW;                                                      \
        for (i_ = 0; i_ < CLUSTER_N; i_++) {                       \
            raft_set_pre_vote(CLUSTER_RAFT(i_), true);             \
        }                                                          \
        ADD(0, 3);                                                 \
        {                                                          \
            ASSIGN(0, 3, RAFT_VOTER);                              \
        }                                                          \
        CLUSTER_STEP_UNTIL_ELAPSED(1000);                          \
    } while (0)

/* Role that the given server has for itself in its own configuration. */
static int ownRole(struct raft *raft)
{
    unsigned i;
    for (i = 0; i < raft->configuration.n; i++) {
        if (raft->configuration.servers[i].id == raft->id) {
            return raft->configuration.servers[i].role;
        }
    }
    return -1;
}

#define ASSERT_LEARNED_SPARE(I)                                       \
    do {                                                              \
        munit_assert_int(ownRole(CLUSTER_RAFT(I)), ==, RAFT_SPARE);   \
        munit_assert_int(CLUSTER_STATE(I), ==, RAFT_FOLLOWER);        \
    } while (0)

/* A voter demoted to spare learns about its own demotion, and the leader stops
 * replicating to it once it has. */
TEST(raft_assign, demoteVoterToSpare, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    raft_index last_index;
    unsigned i;
    THREE_VOTERS;

    ASSIGN(0, 3, RAFT_SPARE);
    /* Sooner than the demotee would start an election. */
    CLUSTER_STEP_UNTIL_ELAPSED(500);
    ASSERT_LEARNED_SPARE(2);

    last_index = raft_last_index(CLUSTER_RAFT(2));
    for (i = 0; i < 5; i++) {
        CLUSTER_MAKE_PROGRESS;
    }
    CLUSTER_STEP_UNTIL_ELAPSED(2000);
    munit_assert_ullong(raft_last_index(CLUSTER_RAFT(2)), ==, last_index);

    return MUNIT_OK;
}

/* The leader stops replicating to the demoted server also when new entries keep
 * being appended. */
TEST(raft_assign, demoteVoterToSpareWhileWriting, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    struct raft_apply reqs[80];
    raft_index last_index = 0;
    unsigned i;
    THREE_VOTERS;

    ASSIGN_SUBMIT(0, 3, RAFT_SPARE);
    for (i = 0; i < 80; i++) {
        if (i == 40) {
            last_index = raft_last_index(CLUSTER_RAFT(2));
        }
        CLUSTER_APPLY_ADD_X(0, &reqs[i], 1, NULL);
        CLUSTER_STEP_UNTIL_ELAPSED(5);
    }
    ASSERT_LEARNED_SPARE(2);
    munit_assert_ullong(raft_last_index(CLUSTER_RAFT(2)), ==, last_index);

    ASSIGN_WAIT;
    CLUSTER_STEP_UNTIL_ELAPSED(2000);

    return MUNIT_OK;
}

/* A voter that is unreachable while being demoted learns about it once it is
 * reachable again. */
TEST(raft_assign, demoteOfflineVoterToSpare, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    CLUSTER_STEP_UNTIL_ELAPSED(5000);
    munit_assert_int(ownRole(CLUSTER_RAFT(2)), ==, RAFT_VOTER);

    CLUSTER_DESATURATE_BOTHWAYS(0, 2);
    CLUSTER_DESATURATE_BOTHWAYS(1, 2);
    CLUSTER_STEP_UNTIL_ELAPSED(10000);
    ASSERT_LEARNED_SPARE(2);

    return MUNIT_OK;
}

/* Like the previous test, but leadership changes while the demoted voter is
 * unreachable: the new leader notices its pre-vote requests. */
TEST(raft_assign, demoteOfflineVoterThenChangeLeader, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    struct raft_transfer transfer;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    CLUSTER_STEP_UNTIL_ELAPSED(2000);
    /* The election helpers don't work with a campaigning node around. */
    munit_assert_int(raft_transfer(CLUSTER_RAFT(0), &transfer, 2, NULL), ==,
                     0);
    CLUSTER_STEP_UNTIL_HAS_LEADER(2000);
    CLUSTER_STEP_UNTIL_ELAPSED(2000);
    munit_assert_int(CLUSTER_LEADER, ==, 1);
    munit_assert_int(ownRole(CLUSTER_RAFT(2)), ==, RAFT_VOTER);

    CLUSTER_DESATURATE_BOTHWAYS(0, 2);
    CLUSTER_DESATURATE_BOTHWAYS(1, 2);
    CLUSTER_STEP_UNTIL_ELAPSED(10000);
    ASSERT_LEARNED_SPARE(2);
    munit_assert_int(CLUSTER_LEADER, ==, 1);

    return MUNIT_OK;
}

/* Time at which node 0 last sent entries or a heartbeat to the server at
 * index I. */
#define LAST_SEND(I) (CLUSTER_RAFT(0)->leader_state.progress[I].last_send)

/* The leader gives up on a demoted server that doesn't answer for an election
 * timeout. */
TEST(raft_assign, demoteOfflineVoterStaysOffline, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    raft_time last_send;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    CLUSTER_STEP_UNTIL_ELAPSED(3000);

    last_send = LAST_SEND(2);
    CLUSTER_STEP_UNTIL_ELAPSED(3000);
    munit_assert_ullong(LAST_SEND(2), ==, last_send);

    return MUNIT_OK;
}

static bool serverThreeIsBeingNotified(struct raft_fixture *f, void *arg)
{
    (void)arg;
    return raft_fixture_get(f, 0)->leader_state.progress[2].demoted;
}

/* A demoted server that comes back after the leader gave up on it is notified
 * again. */
TEST(raft_assign, demoteOfflineVoterReturnsLate, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    CLUSTER_STEP_UNTIL_ELAPSED(3000);
    munit_assert_false(serverThreeIsBeingNotified(&f->cluster, NULL));

    CLUSTER_DESATURATE_BOTHWAYS(0, 2);
    CLUSTER_DESATURATE_BOTHWAYS(1, 2);
    CLUSTER_STEP_UNTIL(serverThreeIsBeingNotified, NULL, 5000);
    /* The request counts as a sign of life. */
    munit_assert_true(CLUSTER_RAFT(0)->leader_state.progress[2].recent_recv);
    CLUSTER_STEP_UNTIL_ELAPSED(500);
    ASSERT_LEARNED_SPARE(2);

    return MUNIT_OK;
}

/* A demoted stand-by learns about it too. */
TEST(raft_assign, demoteStandByToSpare, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    GROW;
    ADD(0, 3);
    {
        ASSIGN(0, 3, RAFT_STANDBY);
    }
    CLUSTER_STEP_UNTIL_ELAPSED(1000);
    munit_assert_int(ownRole(CLUSTER_RAFT(2)), ==, RAFT_STANDBY);

    {
        ASSIGN(0, 3, RAFT_SPARE);
    }
    CLUSTER_STEP_UNTIL_ELAPSED(500);
    ASSERT_LEARNED_SPARE(2);

    return MUNIT_OK;
}

/* A server that is promoted back before learning about its demotion ends up as
 * a voter. */
TEST(raft_assign, demoteThenPromoteOfflineVoter, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    {
        ASSIGN_SUBMIT(0, 3, RAFT_VOTER);
        CLUSTER_STEP_UNTIL_ELAPSED(300);
        CLUSTER_DESATURATE_BOTHWAYS(0, 2);
        CLUSTER_DESATURATE_BOTHWAYS(1, 2);
        ASSIGN_WAIT;
    }
    CLUSTER_STEP_UNTIL_ELAPSED(2000);
    munit_assert_int(ownRole(CLUSTER_RAFT(2)), ==, RAFT_VOTER);
    munit_assert_int(CLUSTER_STATE(2), ==, RAFT_FOLLOWER);
    munit_assert_int(CLUSTER_LEADER, ==, 0);

    return MUNIT_OK;
}

/* A spare whose term is too far ahead is left alone, since it would depose the
 * leader. */
TEST(raft_assign, ignoreSparePreVoteWithHigherTerm, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    raft_term term;
    THREE_VOTERS;

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    CLUSTER_STEP_UNTIL_ELAPSED(3000);
    term = CLUSTER_TERM(0);
    CLUSTER_RAFT(2)->current_term = term + 5;

    CLUSTER_DESATURATE_BOTHWAYS(0, 2);
    CLUSTER_DESATURATE_BOTHWAYS(1, 2);
    CLUSTER_STEP_UNTIL_ELAPSED(10000);
    munit_assert_int(CLUSTER_STATE(0), ==, RAFT_LEADER);
    munit_assert_ullong(CLUSTER_TERM(0), ==, term);
    munit_assert_int(ownRole(CLUSTER_RAFT(2)), ==, RAFT_VOTER);

    return MUNIT_OK;
}

/* A demoted server that fell behind the log gets a snapshot. */
TEST(raft_assign, demoteOfflineVoterBehindSnapshot, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    unsigned i;
    THREE_VOTERS;
    for (i = 0; i < CLUSTER_N; i++) {
        raft_set_snapshot_threshold(CLUSTER_RAFT(i), 3);
        raft_set_snapshot_trailing(CLUSTER_RAFT(i), 1);
    }

    CLUSTER_SATURATE_BOTHWAYS(0, 2);
    CLUSTER_SATURATE_BOTHWAYS(1, 2);
    ASSIGN(0, 3, RAFT_SPARE);
    for (i = 0; i < 10; i++) {
        CLUSTER_MAKE_PROGRESS;
    }
    CLUSTER_STEP_UNTIL_ELAPSED(3000);

    CLUSTER_DESATURATE_BOTHWAYS(0, 2);
    CLUSTER_DESATURATE_BOTHWAYS(1, 2);
    CLUSTER_STEP_UNTIL_ELAPSED(10000);
    munit_assert_int(CLUSTER_N_RECV(2, RAFT_IO_INSTALL_SNAPSHOT), >, 0);
    ASSERT_LEARNED_SPARE(2);

    return MUNIT_OK;
}

/* A demotion that fails to be appended leaves no trace. */
TEST(raft_assign, demoteVoterToSpareNoMemory, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    static struct raft_change req;
    int rv;
    THREE_VOTERS;

    HeapFaultConfig(&f->heap, 0, 1);
    HeapFaultEnable(&f->heap);
    rv = raft_assign(CLUSTER_RAFT(0), &req, 3, RAFT_SPARE, NULL);
    munit_assert_int(rv, ==, RAFT_NOMEM);
    munit_assert_false(CLUSTER_RAFT(0)->leader_state.progress[2].demoted);

    return MUNIT_OK;
}

static bool leaderGotPreVote(struct raft_fixture *f, void *arg)
{
    unsigned *n = arg;
    return raft_fixture_n_recv(f, 0, RAFT_IO_REQUEST_VOTE) > *n;
}

/* A pre-vote request from a voter doesn't count as contact with the leader,
 * unlike one from a demoted server. */
TEST(raft_assign, preVoteFromVoterIsNotContact, setUp, tearDown, 0, NULL)
{
    struct fixture *f = data;
    unsigned n;
    THREE_VOTERS;

    /* Server 3 stops hearing from the leader and starts asking for votes. */
    CLUSTER_SATURATE(0, 2);
    CLUSTER_STEP_UNTIL_ELAPSED(3000);
    n = CLUSTER_N_RECV(0, RAFT_IO_REQUEST_VOTE);
    CLUSTER_STEP_UNTIL(leaderGotPreVote, &n, 5000);

    munit_assert_false(CLUSTER_RAFT(0)->leader_state.progress[2].recent_recv);
    munit_assert_false(CLUSTER_RAFT(0)->leader_state.progress[2].demoted);

    return MUNIT_OK;
}
