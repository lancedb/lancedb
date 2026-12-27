#include <jni.h>
#include "lancedb_py.h"
#include <cstdlib>
#include <cstring>

static const char *py_str(JNIEnv *env, jstring s) {
    return s == nullptr ? nullptr : env->GetStringUTFChars(s, nullptr);
}
static jstring py_json(JNIEnv *env, const char *s) {
    if (s == nullptr) return nullptr;
    jstring out = env->NewStringUTF(s);
    free(const_cast<char *>(s));
    return out;
}
static void py_release(JNIEnv *env, jstring s, const char *c) {
    if (s != nullptr && c != nullptr) env->ReleaseStringUTFChars(s, c);
}

extern "C" {
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeConnect(JNIEnv *env, jclass, jstring uri) {
    const char *u = py_str(env, uri);
    jlong h = reinterpret_cast<jlong>(nb_lancedb_py_connect(u));
    py_release(env, uri, u);
    return h;
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableNames(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_connection_table_names(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeCreateTable(JNIEnv *env, jclass, jlong handle, jstring name, jstring json) {
    const char *n = py_str(env, name);
    const char *j = py_str(env, json);
    jlong h = reinterpret_cast<jlong>(nb_lancedb_py_connection_create_table(reinterpret_cast<const void *>(handle), n, j));
    py_release(env, name, n); py_release(env, json, j);
    return h;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeOpenTable(JNIEnv *env, jclass, jlong handle, jstring name) {
    const char *n = py_str(env, name);
    jlong h = reinterpret_cast<jlong>(nb_lancedb_py_connection_open_table(reinterpret_cast<const void *>(handle), n));
    py_release(env, name, n);
    return h;
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableName(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_table_name(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeCountRows(JNIEnv *env, jclass, jlong handle) {
    return nb_lancedb_py_table_count_rows(reinterpret_cast<const void *>(handle));
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableSchema(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_table_schema(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableToArrow(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_table_to_arrow(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableAddJson(JNIEnv *env, jclass, jlong handle, jstring json) {
    const char *j = py_str(env, json);
    jlong rc = nb_lancedb_py_table_add_json(reinterpret_cast<const void *>(handle), j);
    py_release(env, json, j);
    return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableDelete(JNIEnv *env, jclass, jlong handle, jstring predicate) {
    const char *p = py_str(env, predicate);
    jlong rc = nb_lancedb_py_table_delete(reinterpret_cast<const void *>(handle), p);
    py_release(env, predicate, p);
    return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableSearch(JNIEnv *env, jclass, jlong handle, jstring vector) {
    const char *v = py_str(env, vector);
    jlong q = reinterpret_cast<jlong>(nb_lancedb_py_table_search(reinterpret_cast<const void *>(handle), v));
    py_release(env, vector, v);
    return q;
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryWhere(JNIEnv *env, jclass, jlong q, jstring predicate) {
    const char *p = py_str(env, predicate);
    nb_lancedb_py_query_where(reinterpret_cast<void *>(q), p);
    py_release(env, predicate, p);
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryLimit(JNIEnv *, jclass, jlong q, jlong limit) {
    nb_lancedb_py_query_limit(reinterpret_cast<void *>(q), limit);
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQuerySelect(JNIEnv *env, jclass, jlong q, jstring cols) {
    const char *c = py_str(env, cols);
    nb_lancedb_py_query_select(reinterpret_cast<void *>(q), c);
    py_release(env, cols, c);
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryToArrow(JNIEnv *env, jclass, jlong q) {
    return py_json(env, nb_lancedb_py_query_to_arrow(reinterpret_cast<const void *>(q)));
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryDelete(JNIEnv *, jclass, jlong q) {
    nb_lancedb_py_query_delete(reinterpret_cast<void *>(q));
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeCloseConnection(JNIEnv *, jclass, jlong h) {
    if (h != 0) { nb_lancedb_py_connection_delete(reinterpret_cast<void *>(h)); }
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeCloseTable(JNIEnv *, jclass, jlong h) {
    if (h != 0) { nb_lancedb_py_table_close(reinterpret_cast<void *>(h)); }
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableAddCount(JNIEnv *env, jclass, jlong handle, jstring json) {
    const char *j = py_str(env, json);
    jlong rc = nb_lancedb_py_table_add_count(reinterpret_cast<const void *>(handle), j);
    py_release(env, json, j); return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableDeleteCount(JNIEnv *env, jclass, jlong handle, jstring predicate) {
    const char *p = py_str(env, predicate);
    jlong rc = nb_lancedb_py_table_delete_count(reinterpret_cast<const void *>(handle), p);
    py_release(env, predicate, p); return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableUpdate(JNIEnv *env, jclass, jlong handle, jstring predicate, jstring updates) {
    const char *p = py_str(env, predicate);
    const char *u = py_str(env, updates);
    jlong rc = nb_lancedb_py_table_update(reinterpret_cast<const void *>(handle), p, u);
    py_release(env, predicate, p); py_release(env, updates, u); return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableCreateIndex(JNIEnv *env, jclass, jlong handle, jstring column, jstring cfg) {
    const char *c = py_str(env, column);
    const char *j = py_str(env, cfg);
    jlong rc = nb_lancedb_py_table_create_index(reinterpret_cast<const void *>(handle), c, j);
    py_release(env, column, c); py_release(env, cfg, j); return rc;
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableListIndices(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_table_list_indices(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableMergeInsert(JNIEnv *env, jclass, jlong handle, jstring on, jstring rows) {
    const char *o = py_str(env, on);
    const char *r = py_str(env, rows);
    jlong rc = nb_lancedb_py_table_merge_insert(reinterpret_cast<const void *>(handle), o, r);
    py_release(env, on, o); py_release(env, rows, r); return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableVersion(JNIEnv *, jclass, jlong handle) {
    return nb_lancedb_py_table_version(reinterpret_cast<const void *>(handle));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableRestore(JNIEnv *, jclass, jlong handle, jlong version) {
    return nb_lancedb_py_table_restore(reinterpret_cast<const void *>(handle), version);
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeTableAddColumns(JNIEnv *env, jclass, jlong handle, jstring defs) {
    const char *d = py_str(env, defs);
    jlong rc = nb_lancedb_py_table_add_columns(reinterpret_cast<const void *>(handle), d);
    py_release(env, defs, d); return rc;
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryOffset(JNIEnv *, jclass, jlong q, jlong offset) {
    nb_lancedb_py_query_offset(reinterpret_cast<void *>(q), offset);
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryFts(JNIEnv *env, jclass, jlong q, jstring text, jstring cols) {
    const char *t = py_str(env, text);
    const char *c = py_str(env, cols);
    nb_lancedb_py_query_fts(reinterpret_cast<void *>(q), t, c);
    py_release(env, text, t); py_release(env, cols, c);
}
JNIEXPORT void JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeQueryDistanceMetric(JNIEnv *env, jclass, jlong q, jstring metric) {
    const char *m = py_str(env, metric);
    nb_lancedb_py_query_distance_metric(reinterpret_cast<void *>(q), m);
    py_release(env, metric, m);
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeConnectionCreateNamespace(JNIEnv *env, jclass, jlong handle, jstring path) {
    const char *p = py_str(env, path);
    jlong rc = nb_lancedb_py_connection_create_namespace(reinterpret_cast<const void *>(handle), p);
    py_release(env, path, p); return rc;
}
JNIEXPORT jstring JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeConnectionListNamespaces(JNIEnv *env, jclass, jlong handle) {
    return py_json(env, nb_lancedb_py_connection_list_namespaces(reinterpret_cast<const void *>(handle)));
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeConnectionDropTable(JNIEnv *env, jclass, jlong handle, jstring name) {
    const char *n = py_str(env, name);
    jlong rc = nb_lancedb_py_connection_drop_table(reinterpret_cast<const void *>(handle), n);
    py_release(env, name, n); return rc;
}
JNIEXPORT jlong JNICALL Java_org_bytedeco_lancedb_LanceDB_00024Native_nativeConnectionCreateMaterializedView(JNIEnv *env, jclass, jlong handle, jstring name, jstring query) {
    const char *n = py_str(env, name);
    const char *q = py_str(env, query);
    jlong rc = nb_lancedb_py_connection_create_materialized_view(reinterpret_cast<const void *>(handle), n, q);
    py_release(env, name, n); py_release(env, query, q); return rc;
}
}
