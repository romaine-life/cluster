// ix/cluster's doors (kb ix-doors-declared-in-c-generated-at-build; ix/decl's decl_doors.h): the Kubernetes APIs its
// watch reads and annotates (src/watch.c). The build makes the only code that calls them (<cluster_doors.h>), and
// ix.exe says them in its record. Both go with CI and delivery once ix is born.
#define CLUSTER_DOORS(IN, OUT, KEEPS)                                                                              \
    OUT(home, "https://cluster.home.romaine.life", DECL_DOOR_BY_OPENBAO | DECL_DOOR_BOOTSTRAP,                     \
        "the home cluster's API through the home Gateway: its Argo CD apps watched, a sync asked for, for the "    \
        "PR tools' delivery and strip-owner")                                                                      \
    OUT(argo, "https://argocd.romaine.life", DECL_DOOR_BY_TOKEN | DECL_DOOR_BOOTSTRAP,                             \
        "Argo CD on AKS, with the token auth.romaine.life signs for this PC: the apps there, auth's server "      \
        "among them")
