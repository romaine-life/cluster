// cluster's database (kb ix-backend-canopus): the one record of the last reading, kept by the backend.
#ifndef CLUSTER_DATABASE_H
#define CLUSTER_DATABASE_H

#include <base.h>
#include <house.h>
#include <language/backend.h>
#include <language/database.h>

// The database declared for the backend, on every one of its PCs alike; kept is the caller's, and stays where it is.
STATUS enum status cluster_database_init(struct lang_backend *kept, struct error *err);

// Opens this PC's copy of it, once its member of the backend is started: from then on cluster's calls are answered here.
STATUS enum status cluster_database_open(struct house_host *host, struct lang_backend *kept, struct lang_db **out,
                                         struct error *err);

#endif
