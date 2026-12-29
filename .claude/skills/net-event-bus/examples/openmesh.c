/* Two programs that know nothing of each other meet on an open mesh.
 *
 * An open mesh is one that anybody may join with its public descriptor.
 * net_org_join_open_mesh is the whole of it: the program gets an identity
 * there, which it keeps, and a hub that carries it to everybody else. Nobody
 * exchanges keys or addresses, and no hub operator is asked.
 *
 * The other side of that: whoever is on the mesh can call what you serve.
 *
 * NET_OPEN_MESH names the mesh, as "<descriptor file or text>#<root key>". For
 * one of your own on this machine, from a checkout of Net:
 *
 *     cargo run -p net-mesh-sdk --example open_mesh_hub
 *
 * This one stops at the session between the two; for calls over it, see
 * failover.c. Build:
 *
 *     gcc openmesh.c -lnet -lpthread -ldl -lm
 *
 * Expected final line: RESULT ok mesh=street path=relayed
 */

#include "net.go.h"
#include "net_org.h"

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

typedef struct {
    net_meshnode_t *node;
    net_org_open_mesh_t *open_mesh;
} program_t;

static int join(program_t *p, const char *app) {
    /* Only so that the example leaves little behind: a directory of its own.
     * With NULL the identity is kept beside the CLI's state, and the next run
     * has it again. */
    char state[] = "/tmp/openmesh-XXXXXX";
    char dir[64];
    if (!mkdtemp(state)) return -1;
    snprintf(dir, sizeof dir, "%s/state", state);

    char *err = NULL;
    int rc = net_org_join_open_mesh(getenv("NET_OPEN_MESH"), app, NULL, dir, NULL,
                                    0, &p->node, &p->open_mesh, &err);
    if (rc != NET_ORG_OK) {
        fprintf(stderr, "join as %s: %s\n", app, err ? err : "no mesh was named");
        net_org_free_cstring(err);
    }
    return rc;
}

static void leave(program_t *p) {
    net_mesh_shutdown(p->node);
    net_org_open_mesh_free(&p->open_mesh);
    net_mesh_free(p->node);
}

int main(void) {
    if (net_org_check_abi_version(NET_ORG_ABI_VERSION) != NET_ORG_OK) return 1;

    program_t one, two; /* Usually on another machine. */
    if (join(&one, "one") != NET_ORG_OK || join(&two, "two") != NET_ORG_OK) return 1;

    /* Both are attached to the hub and not to each other. This opens a session
     * between them, encrypted end to end; the hub only carries it. It fails
     * until the announcement of the other one has arrived. */
    int path = -1;
    for (int i = 0; i < 200 && path < 0; i++) {
        char *err = NULL;
        path = net_org_ensure_session(net_mesh_arc_clone(one.node),
                                      net_mesh_node_id(two.node), 5000, &err);
        net_org_free_cstring(err);
        if (path < 0) usleep(100000);
    }

    char *name = NULL;
    uint64_t hub = 0;
    int attached = net_org_open_mesh_status(one.open_mesh, &name, &hub, NULL);
    static const char *PATHS[] = {"none", "existing", "direct", "relayed"};
    printf("RESULT %s mesh=%s path=%s\n", attached == 1 && path > 0 ? "ok" : "failed",
           name ? name : "?", PATHS[path > 0 ? path : 0]);
    net_org_free_cstring(name);

    leave(&one);
    leave(&two);
    return path > 0 ? 0 : 1;
}
