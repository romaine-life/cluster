// cluster's database (cluster_database.h): its records' declaration and functions (the language's,
// records.inc), and its opening.
#include "cluster_database.h"

#include "cluster/records.h"
#include "cluster/records.inc"

enum status cluster_database_init(struct lang_backend *kept, struct error *err) {
    return lang_backend_init(kept, &cluster_records_tables, err);
}

enum status cluster_database_open(struct house_host *host, struct lang_backend *kept, struct lang_db **out,
                                    struct error *err) {
    const struct lang_db_options options = {.tables = &cluster_records_tables, .backend = kept};
    if (lang_db_open(host, &options, out, err) != status_ok) {
        return status_failed;
    }
    if (cluster_records_declare(host, err) == status_ok) {
        return status_ok;
    }
    struct error closing;
    (void)lang_db_close(*out, &closing); // what stopped it is said in err
    *out = nullptr;
    return status_failed;
}
