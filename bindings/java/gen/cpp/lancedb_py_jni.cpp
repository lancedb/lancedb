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

}
