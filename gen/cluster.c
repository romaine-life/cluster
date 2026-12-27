// cluster's generator: its record in a database of its own, and its named calls (the language's lang_gen_database, kb
// ix-golden-paths-not-acls), from their definitions embedded here, into out/gen/.../cluster/. types.h is what both halves
// know; calls.h the screen's half; records.h the backend's.
#include "language/generate.h"

static const unsigned char records_proto[] = {
#embed "cluster/records.proto"
};
static const unsigned char calls_proto[] = {
#embed "cluster/calls.proto"
};

int main(int argc, char **argv) {
    static const struct lang_gen_source files[] = {{"records.proto", records_proto, sizeof records_proto},
                                                   {"calls.proto", calls_proto, sizeof calls_proto}};
    return lang_gen_database(argc, argv, files, 2, "cluster", "cluster_", "cluster");
}
