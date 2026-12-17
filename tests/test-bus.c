/* test-bus.c — a burst through the bus arrives whole.
 *
 * A page load publishes a couple of dozen requests at once. With NNG's default
 * send queue of 16 per connection, the sender's pub socket and the forwarder's
 * both dropped some, without a word, and the sender waited out its timeout
 * (actorfield/actor-mesh#15). The client sockets here are sized as an actor's
 * are (runtime/actor.c).
 */
#define _POSIX_C_SOURCE 200809L
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <nng/nng.h>
#include <nng/protocol/pubsub0/pub.h>
#include <nng/protocol/pubsub0/sub.h>
#include "../runtime/bus.h"

#define SUB_URL "tcp://127.0.0.1:55666"
#define PUB_URL "tcp://127.0.0.1:55667"
#define BURST   64
#define ROUNDS  3

static int failures = 0;
static volatile int g_stop = 0;

#define CHECK(c, ...) do { printf(__VA_ARGS__); printf((c) ? ": PASS\n" : ": FAIL\n"); if (!(c)) failures++; } while (0)

static void ms(int n) { struct timespec t = {n / 1000, (n % 1000) * 1000000L}; nanosleep(&t, NULL); }

static void* forward(void* arg) {
    bus_t* b = arg;
    while (!g_stop) bus_forward_once(b);
    return NULL;
}

/* Publish BURST frames at once to a subscriber that only starts reading after
   `busy_ms`, as a worker does once its handler returns, and count what it gets. */
static int delivered_after(int busy_ms) {
    nng_socket sub, pub;
    nng_sub0_open(&sub);
    bus_size_queues(sub);
    nng_socket_set(sub, NNG_OPT_SUB_SUBSCRIBE, "", 0);
    nng_socket_set_ms(sub, NNG_OPT_RECVTIMEO, 500);
    nng_dial(sub, PUB_URL, NULL, 0);
    nng_pub0_open(&pub);
    bus_size_queues(pub);
    nng_dial(pub, SUB_URL, NULL, 0);
    ms(300); /* pub/sub drops whatever is sent before the connections are up */

    char frame[512] = {0};
    for (int i = 0; i < BURST; i++) {
        snprintf(frame, sizeof(frame), "req-%02d", i);
        nng_send(pub, frame, sizeof(frame), 0);
    }
    ms(busy_ms);

    int    got = 0;
    char   buf[512];
    size_t sz;
    for (;;) {
        sz = sizeof(buf);
        if (nng_recv(sub, buf, &sz, 0) != 0) break;
        got++;
    }
    nng_close(pub);
    nng_close(sub);
    return got;
}

static int sendbuf_with(const char* env) {
    if (env) setenv("MESH_QUEUE_LEN", env, 1);
    else unsetenv("MESH_QUEUE_LEN");
    nng_socket s;
    int v = 0;
    nng_pub0_open(&s);
    bus_size_queues(s);
    nng_socket_get_int(s, NNG_OPT_SENDBUF, &v);
    nng_close(s);
    return v;
}

int main(void) {
    CHECK(sendbuf_with(NULL) == 1024, "queues default to 1024");
    CHECK(sendbuf_with("64") == 64, "MESH_QUEUE_LEN sets them");
    CHECK(sendbuf_with("100000") == 8192, "and is held to NNG's 8192");
    CHECK(sendbuf_with("junk") == 1024, "a bad value keeps the default");
    CHECK(sendbuf_with("1024abc") == 1024 && sendbuf_with("512abc") == 1024, "so does a number with junk after it");
    CHECK(sendbuf_with("99999999999999999999999") == 8192, "and an out-of-range one is held to the limit");
    unsetenv("MESH_QUEUE_LEN");

    bus_t bus;
    if (bus_open(&bus, SUB_URL, PUB_URL) != 0) {
        printf("bus_open: FAIL\n");
        return 1;
    }
    pthread_t t;
    pthread_create(&t, NULL, forward, &bus);

    for (int r = 1; r <= ROUNDS; r++) {
        int n = delivered_after(0);
        CHECK(n == BURST, "round %d, read at once: %d of %d", r, n, BURST);
        n = delivered_after(1000);
        CHECK(n == BURST, "round %d, read after a busy second: %d of %d", r, n, BURST);
    }

    g_stop = 1;
    pthread_join(t, NULL);
    bus_close(&bus);
    printf(failures ? "FAILED\n" : "PASSED\n");
    return failures ? 1 : 0;
}
