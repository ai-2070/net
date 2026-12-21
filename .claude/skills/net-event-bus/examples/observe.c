/*
 * What the drop counters actually tell you (C).
 *
 * Build: gcc observe.c -lnet -lpthread -ldl -lm && ./a.out
 *
 * THE POINT OF THIS FILE, AND IT IS NOT WHAT YOU EXPECT.
 *
 * The usual advice — "backpressure is silent, so watch events_dropped" — is
 * wrong for the one mode where it matters most, and that mode is the default.
 *
 * events_dropped sits at the producer boundary: it counts what the bus refused
 * from you, not what was lost after it was accepted.
 *
 *   - DropOldest (the default) evicts to make room, so ingesting always
 *     succeeds and events_dropped never moves. The loss shows only in
 *     events_evicted, which net_stats_t does not have (its layout is fixed):
 *     read it from net_stats, the JSON form.
 *   - DropNewest and FailProducer refuse the producer instead, so the ingest
 *     call and events_dropped both see it.
 *
 * The exact counts differ between bindings. The shape is what matters, not the
 * numbers.
 *
 * NOTE ON HEADERS: this uses net.h, the event-bus header. It cannot be combined
 * in one translation unit with net.go.h (mesh, capabilities, channels) — both
 * use the NET_SDK_H guard and net.go.h is not a superset.
 */

#include "net.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define EVENTS 20000

static int measure(const char *mode, const char *config) {
    net_handle_t node = net_init(config);
    if (!node) {
        fprintf(stderr, "net_init failed for %s\n", mode);
        return 1;
    }

    const char *json = "{\"seq\":1}";
    /* One batch, which the shard takes without letting its drain worker in,
     * so the buffer overflows every time. Ingested one by one, the events
     * race the worker, which may keep up and lose nothing. */
    static const char *events[EVENTS];
    static size_t lens[EVENTS];
    for (int i = 0; i < EVENTS; i++) {
        events[i] = json;
        lens[i] = strlen(json);
    }
    int taken = net_ingest_raw_batch(node, events, lens, EVENTS);
    if (taken < 0) {
        fprintf(stderr, "net_ingest_raw_batch failed: %d\n", taken);
        net_shutdown(node);
        return 1;
    }
    long refused = EVENTS - taken;

    char json_stats[1024];
    int written = net_stats(node, json_stats, sizeof json_stats - 1);
    if (written < 0) {
        fprintf(stderr, "net_stats failed\n");
        net_shutdown(node);
        return 1;
    }
    json_stats[written] = '\0';
    const char *key = "\"events_evicted\":";
    const char *found = strstr(json_stats, key);
    unsigned long long evicted = found ? strtoull(found + strlen(key), NULL, 10) : 0;

    net_stats_t stats;
    if (net_stats_ex(node, &stats) < 0) {
        fprintf(stderr, "net_stats_ex failed\n");
        net_shutdown(node);
        return 1;
    }

    printf("%-14s ingested=%-6llu dropped=%-6llu evicted=%-6llu batches=%-6llu refused=%ld\n",
           mode,
           (unsigned long long)stats.events_ingested,
           (unsigned long long)stats.events_dropped,
           evicted,
           (unsigned long long)stats.batches_dispatched,
           refused);

    net_shutdown(node);
    return 0;
}

int main(void) {
    printf("20,000 events into a 1024-slot buffer, nothing consuming:\n\n");

    /* ring_buffer_capacity must be a power of two and >= 1024. Either casing
     * of backpressure_mode parses; an unrecognised value is rejected. */
    if (measure("DropOldest",
                "{\"num_shards\":1,\"ring_buffer_capacity\":1024,"
                "\"backpressure_mode\":\"DropOldest\"}")) return 1;
    if (measure("DropNewest",
                "{\"num_shards\":1,\"ring_buffer_capacity\":1024,"
                "\"backpressure_mode\":\"DropNewest\"}")) return 1;
    if (measure("FailProducer",
                "{\"num_shards\":1,\"ring_buffer_capacity\":1024,"
                "\"backpressure_mode\":\"FailProducer\"}")) return 1;

    printf("\nDropOldest tells the producer nothing — and it is the default.\n");
    printf("Watch evicted. The other two refuse, so ingest and dropped agree.\n");
    return 0;
}
