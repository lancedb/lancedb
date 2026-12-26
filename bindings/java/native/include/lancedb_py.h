#ifndef LANCEDB_PY_H
#define LANCEDB_PY_H
#include <stdint.h>
#include <stdbool.h>
#ifdef __cplusplus
extern "C" {
#endif
void * nb_lancedb_py_connect(const char *uri);
const char * nb_lancedb_py_connection_table_names(const void *handle);
void * nb_lancedb_py_connection_create_table(const void *handle, const char *name, const char *batches_json);
void * nb_lancedb_py_connection_open_table(const void *handle, const char *name);
const char * nb_lancedb_py_table_name(const void *handle);
int64_t nb_lancedb_py_table_count_rows(const void *handle);
const char * nb_lancedb_py_table_schema(const void *handle);
const char * nb_lancedb_py_table_to_arrow(const void *handle);
int64_t nb_lancedb_py_table_add_json(const void *handle, const char *batches_json);
int64_t nb_lancedb_py_table_delete(const void *handle, const char *predicate);
void * nb_lancedb_py_table_search(const void *handle, const char *vector_json);
void nb_lancedb_py_query_where(void *q, const char *predicate);
void nb_lancedb_py_query_limit(void *q, int64_t limit);
void nb_lancedb_py_query_select(void *q, const char *columns_json);
const char * nb_lancedb_py_query_to_arrow(const void *q);
void nb_lancedb_py_connection_delete(void *handle);
void nb_lancedb_py_table_close(void *handle);
void nb_lancedb_py_query_delete(void *q);
#ifdef __cplusplus
}
#endif
#endif
