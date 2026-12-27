/*
 * exclusive_island.c — holding an island that no other node holds, from C
 * (net.go.h, "Exclusive island claims").
 *
 * H hosts an island and decides alone who holds it; A and B want it. Checked
 * against the header:
 *
 *   - while H has just started it votes for nobody, which reads as
 *     NET_ERR_ISLAND_TOO_FEW_VOTERS and not as "taken";
 *   - A holds it, and then B finds nothing (out_found = 0, NULL);
 *   - a release wakes a thread in _wait_lost and lets B in at once, with a
 *     higher fencing token; a second release says that the claim is over;
 *   - _free without a release gives the island back too;
 *   - a claim outlives its node: it is lost, and it can still be asked,
 *     released and freed.
 *
 * Takes some 45 s: the 30 s for which H abstains are real.
 */

#include <stdio.h>
#include <string.h>

#include "net.go.h"

#include "consumer_util.h"
#include "loaded_module.h"

#define ISLAND 0xE5
#define CRITERIA "{\"tags_all\":[\"gpu:h100\"]}"

static const char* RECORD =
    "{\"id\":229,\"units\":[0,1],\"capabilities\":[],\"load\":0.1,\"p50_latency_us\":800}";

/* Claim until it succeeds. The host publishes again meanwhile: a record lives
 * for 30 s. */
static net_island_claim_t* claim_within(net_meshnode_t* host, net_meshnode_t* node, unsigned ms) {
    net_island_claim_t* claim = NULL;
    int found = 0;
    unsigned waited;
    for (waited = 0; waited < ms; waited += 100) {
        if (waited % 1000 == 0) {
            net_mesh_publish_island_topology(host, RECORD, NULL);
        }
        if (net_mesh_claim_island_exclusive(node, CRITERIA, &found, &claim) == 0 && found) {
            return claim;
        }
        cu_sleep_ms(100);
    }
    return NULL;
}

typedef struct {
    net_island_claim_t* claim;
    int rc, reason;
} waiter;

static void wait_lost(void* p) {
    waiter* w = (waiter*)p;
    w->rc = net_island_claim_wait_lost(w->claim, 60000, &w->reason);
}

int main(void) {
    static const clm_fn_t used[] = {
        CU_MESH_FNS,
        CLM_FN(net_mesh_start),
        CLM_FN(net_mesh_shutdown),
        CLM_FN(net_mesh_free),
        CLM_FN(net_mesh_announce_capabilities),
        CLM_FN(net_mesh_publish_island_topology),
        CLM_FN(net_mesh_match_islands),
        CLM_FN(net_mesh_claim_island_exclusive),
        CLM_FN(net_island_claim_island),
        CLM_FN(net_island_claim_fencing_token),
        CLM_FN(net_island_claim_check),
        CLM_FN(net_island_claim_wait_lost),
        CLM_FN(net_island_claim_release),
        CLM_FN(net_island_claim_free),
    };
    net_meshnode_t *h = NULL, *a = NULL, *b = NULL;
    net_island_claim_t *held = NULL, *none = NULL;
    char h_addr[32], a_addr[32], b_addr[32];
    uint64_t token, ids[4];
    size_t count = 0;
    int found = -1, reason = -1, waited;
    cu_thread* thread;
    waiter w;

    if (clm_check_loaded_module(used, sizeof used / sizeof used[0]) != 0) {
        return 2;
    }
    if (cu_net_init() != 0) {
        printf("FAIL setup: cu_net_init\n");
        return 1;
    }
    CU_CHECK_RC("bring-up: H", cu_mesh_build(0xE1, &h, h_addr, sizeof h_addr), 0);
    CU_CHECK_RC("bring-up: A", cu_mesh_build(0xE2, &a, a_addr, sizeof a_addr), 0);
    CU_CHECK_RC("bring-up: B", cu_mesh_build(0xE3, &b, b_addr, sizeof b_addr), 0);
    CU_CHECK_RC("bring-up: A to H", cu_mesh_handshake(h, a, h_addr), 0);
    CU_CHECK_RC("bring-up: B to H", cu_mesh_handshake(h, b, h_addr), 0);
    CU_CHECK_RC("bring-up: start H", net_mesh_start(h), 0);
    CU_CHECK_RC("bring-up: start A", net_mesh_start(a), 0);
    CU_CHECK_RC("bring-up: start B", net_mesh_start(b), 0);
    CU_CHECK_RC("A announces", net_mesh_announce_capabilities(a, "{\"tags\":[]}"), 0);
    CU_CHECK_RC("B announces", net_mesh_announce_capabilities(b, "{\"tags\":[]}"), 0);
    CU_CHECK_RC("H announces its host tag", net_mesh_announce_capabilities(h, "{\"tags\":[\"gpu:h100\"]}"), 0);
    for (waited = 0; waited < 15000 && count == 0; waited += 100) {
        net_mesh_publish_island_topology(h, RECORD, NULL);
        cu_sleep_ms(100);
        net_mesh_match_islands(a, CRITERIA, ids, 4, &count);
    }
    CU_CHECK("A sees the island", count == 1 && ids[0] == ISLAND);

    CU_CHECK_RC("claim: H has just started", net_mesh_claim_island_exclusive(a, CRITERIA, &found, &held),
                NET_ERR_ISLAND_TOO_FEW_VOTERS);
    CU_CHECK("claim: nothing is held after an error", found == 0 && held == NULL);
    CU_CHECK_RC("claim: unparseable criteria", net_mesh_claim_island_exclusive(a, "{", &found, &held),
                NET_ERR_GANG_INVALID);
    CU_CHECK_RC("claim: nothing matches",
                net_mesh_claim_island_exclusive(a, "{\"tags_all\":[\"gpu:none\"]}", &found, &held), 0);
    CU_CHECK("claim: not found", found == 0 && held == NULL);

    held = claim_within(h, a, 45000);
    CU_CHECK("A holds the island", held != NULL);
    CU_CHECK("_island", net_island_claim_island(held) == ISLAND);
    token = net_island_claim_fencing_token(held);
    CU_CHECK("_fencing_token", token != 0);
    CU_CHECK_RC("_check: held", net_island_claim_check(held, &reason), 0);
    CU_CHECK_RC("_check: no reason", reason, 0);
    CU_CHECK_RC("_wait_lost: still held after the timeout", net_island_claim_wait_lost(held, 50, NULL), 0);
    CU_CHECK_RC("B claims", net_mesh_claim_island_exclusive(b, CRITERIA, &found, &none), 0);
    CU_CHECK("B finds nothing", found == 0 && none == NULL);

    w.claim = held;
    w.rc = w.reason = -1;
    thread = cu_thread_start(wait_lost, &w);
    CU_CHECK("a thread waits for the loss", thread != NULL);
    cu_sleep_ms(100);
    CU_CHECK_RC("_release", net_island_claim_release(held), 0);
    cu_thread_join(thread);
    CU_CHECK_RC("_wait_lost: woken by the release", w.rc, NET_ERR_ISLAND_CLAIM_LOST);
    CU_CHECK_RC("_wait_lost: reason released", w.reason, 4);
    CU_CHECK_RC("_release: a second time", net_island_claim_release(held), NET_ERR_ISLAND_CLAIM_LOST);
    net_island_claim_free(held);

    held = claim_within(h, b, 10000);
    CU_CHECK("B holds it next", held != NULL);
    CU_CHECK("its token is higher", net_island_claim_fencing_token(held) > token);
    token = net_island_claim_fencing_token(held);
    net_island_claim_free(held);
    held = claim_within(h, a, 10000);
    CU_CHECK("A holds it after B freed the claim without a release", held != NULL);
    CU_CHECK("its token is higher again", net_island_claim_fencing_token(held) > token);

    CU_CHECK_RC("net_mesh_shutdown: A, with a claim", net_mesh_shutdown(a), 0);
    net_mesh_free(a);
    CU_CHECK_RC("_wait_lost: the node is gone", net_island_claim_wait_lost(held, 25000, &reason),
                NET_ERR_ISLAND_CLAIM_LOST);
    CU_CHECK_RC("_wait_lost: reason shutdown", reason, 3);
    CU_CHECK_RC("_release: it was lost", net_island_claim_release(held), NET_ERR_ISLAND_CLAIM_LOST);
    net_island_claim_free(held);

    CU_CHECK_RC("NULL claim: _check", net_island_claim_check(NULL, NULL), NET_ERR_NULL_POINTER);
    CU_CHECK_RC("NULL claim: _wait_lost", net_island_claim_wait_lost(NULL, 0, NULL), NET_ERR_NULL_POINTER);
    CU_CHECK_RC("NULL claim: _release", net_island_claim_release(NULL), NET_ERR_NULL_POINTER);
    CU_CHECK("NULL claim: _island and _fencing_token",
             net_island_claim_island(NULL) == 0 && net_island_claim_fencing_token(NULL) == 0);
    net_island_claim_free(NULL);
    CU_SURVIVED("NULL claim: _free");

    CU_CHECK_RC("net_mesh_shutdown: B", net_mesh_shutdown(b), 0);
    CU_CHECK_RC("net_mesh_shutdown: H", net_mesh_shutdown(h), 0);
    net_mesh_free(b);
    net_mesh_free(h);
    return cu_finish();
}
