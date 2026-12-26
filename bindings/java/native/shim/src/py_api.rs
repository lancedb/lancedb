// High-level Python-compatible LanceDB entry points (mirrors lancedb.connect,
// Connection.create_table / open_table, Table.search, Query.where / limit / to_arrow).
use std::sync::Arc;
use arrow_array::{RecordBatch, cast::AsArray};
use arrow_schema::SchemaRef;
use futures::TryStreamExt;
use crate::{Connection, Table, query::{ExecutableQuery, HasQuery, Query, VectorQuery}};

fn nb_block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all().build().expect("tokio runtime")
        .block_on(f)
}

fn to_c_string(s: impl AsRef<str>) -> *const std::ffi::c_char {
    std::ffi::CString::new(s.as_ref()).unwrap_or_default().into_raw()
}

fn json_to_batches(json_str: &str) -> Result<(SchemaRef, Vec<RecordBatch>), ()> {
    let v: serde_json::Value = serde_json::from_str(json_str).map_err(|_| ())?;
    let arr = v.as_array().ok_or(())?;
    if arr.is_empty() { return Err(()); }
    let mut fields: Vec<(String, arrow_schema::DataType)> = Vec::new();
    for (k, val) in arr[0].as_object().ok_or(())? {
        let dt = match val {
            serde_json::Value::Number(n) if n.is_f64() => arrow_schema::DataType::Float64,
            serde_json::Value::Number(_) => arrow_schema::DataType::Int64,
            serde_json::Value::Bool(_) => arrow_schema::DataType::Boolean,
            serde_json::Value::Array(_) => arrow_schema::DataType::FixedSizeList(
                Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, true)),
                match val.as_array() { Some(a) => a.len() as i32, None => 0 },
            ),
            _ => arrow_schema::DataType::Utf8,
        };
        fields.push((k.clone(), dt));
    }
    let schema = Arc::new(arrow_schema::Schema::new(
        fields.iter().map(|(k, dt)| arrow_schema::Field::new(k, dt.clone(), true)).collect::<Vec<_>>()
    ));
    let mut cols: std::collections::BTreeMap<String, Vec<serde_json::Value>> = std::collections::BTreeMap::new();
    for row in arr {
        let obj = row.as_object().ok_or(())?;
        for field in schema.fields().iter() {
            let name = field.name();
            let v = obj.get(name).cloned().unwrap_or(serde_json::Value::Null);
            cols.entry(name.clone()).or_default().push(v);
        }
    }
    let arrays: Vec<Arc<dyn arrow_array::Array>> = schema.fields().iter().map(|field| -> Result<Arc<dyn arrow_array::Array>, ()> {
        let vals = cols.get(field.name()).map(Vec::as_slice).unwrap_or(&[]);
        match field.data_type() {
            arrow_schema::DataType::Int64 => Ok(Arc::new(arrow_array::Int64Array::from(
                vals.iter().map(|v| v.as_i64()).collect::<Vec<_>>()
            )) as Arc<dyn arrow_array::Array>),
            arrow_schema::DataType::Float64 => Ok(Arc::new(arrow_array::Float64Array::from(
                vals.iter().map(|v| v.as_f64()).collect::<Vec<_>>()
            ))),
            arrow_schema::DataType::Boolean => Ok(Arc::new(arrow_array::BooleanArray::from(
                vals.iter().map(|v| v.as_bool()).collect::<Vec<_>>()
            ))),
            arrow_schema::DataType::Utf8 => Ok(Arc::new(arrow_array::StringArray::from(
                vals.iter().map(|v| v.as_str().map(str::to_string)).collect::<Vec<_>>()
            ))),
            arrow_schema::DataType::FixedSizeList(_, dim) => {
                let dim = *dim as usize;
                let mut flat: Vec<f32> = Vec::with_capacity(vals.len() * dim);
                for v in vals {
                    let vec = v.as_array().map(Vec::as_slice).unwrap_or(&[]);
                    for d in 0..dim { flat.push(vec.get(d).and_then(|x| x.as_f64()).unwrap_or(0.0) as f32); }
                }
                let values = Arc::new(arrow_array::Float32Array::from(flat)) as Arc<dyn arrow_array::Array>;
                Ok(Arc::new(arrow_array::FixedSizeListArray::try_new(
                    Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, true)),
                    dim as i32, values, None,
                ).map_err(|_| ())?))
            }
            _ => Ok(Arc::new(arrow_array::StringArray::from(vec![None::<String>; vals.len()]))),
        }
    }).collect::<Result<Vec<_>, ()>>()?;
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|_| ())?;
    Ok((schema, vec![batch]))
}

fn batches_to_json(batches: &[RecordBatch]) -> *const std::ffi::c_char {
    let mut out = Vec::new();
    for batch in batches {
        let cols: Vec<serde_json::Value> = (0..batch.num_columns()).map(|i| {
            let col = batch.column(i);
            let name = batch.schema().field(i).name().clone();
            let vals: Vec<serde_json::Value> = match col.data_type() {
                arrow_schema::DataType::Int64 => col.as_primitive::<arrow_array::types::Int64Type>()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::Int32 => col.as_primitive::<arrow_array::types::Int32Type>()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::Float32 => col.as_primitive::<arrow_array::types::Float32Type>()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::Float64 => col.as_primitive::<arrow_array::types::Float64Type>()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::Utf8 => col.as_string::<i32>()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::Boolean => col.as_boolean()
                    .iter().map(|v| serde_json::json!(v)).collect(),
                arrow_schema::DataType::FixedSizeList(_, dim) => {
                    let vals = col.as_fixed_size_list().values()
                        .as_primitive::<arrow_array::types::Float32Type>();
                    let dim = *dim as usize;
                    (0..col.len()).map(|r| {
                        let v: Vec<f32> = (0..dim).map(|d| vals.value(r * dim + d)).collect();
                        serde_json::json!(v)
                    }).collect()
                }
                _ => (0..col.len()).map(|_| serde_json::Value::Null).collect(),
            };
            serde_json::json!({"name": name, "values": vals})
        }).collect();
        out.push(serde_json::json!({"rows": batch.num_rows(), "columns": cols}));
    }
    to_c_string(serde_json::to_string(&out).unwrap_or_else(|_| "[]".to_string()))
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connect(uri: *const std::ffi::c_char) -> *mut Connection {
    if uri.is_null() { return std::ptr::null_mut(); }
    let uri = unsafe { std::ffi::CStr::from_ptr(uri) }.to_str().unwrap_or_default();
    let conn = crate::connect(uri);
    match nb_block_on(conn.execute()) {
        Ok(c) => Box::into_raw(Box::new(c)),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_table_names(handle: *const Connection) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    let conn = unsafe { &*handle };
    let tables = nb_block_on(conn.table_names().execute()).unwrap_or_default();
    to_c_string(serde_json::to_string(&tables).unwrap_or_else(|_| "[]".to_string()))
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_create_table(
    handle: *const Connection,
    name: *const std::ffi::c_char,
    batches_json: *const std::ffi::c_char,
) -> *mut Table {
    if handle.is_null() || name.is_null() { return std::ptr::null_mut(); }
    let conn = unsafe { &*handle };
    let name = unsafe { std::ffi::CStr::from_ptr(name) }.to_str().unwrap_or_default();
    let json_str = if batches_json.is_null() { "[]" } else {
        unsafe { std::ffi::CStr::from_ptr(batches_json) }.to_str().unwrap_or("[]")
    };
    let (_, batches) = match json_to_batches(json_str) { Ok(v) => v, Err(_) => return std::ptr::null_mut() };
    match nb_block_on(conn.create_table(name, batches).execute()) {
        Ok(t) => Box::into_raw(Box::new(t)),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_open_table(
    handle: *const Connection,
    name: *const std::ffi::c_char,
) -> *mut Table {
    if handle.is_null() || name.is_null() { return std::ptr::null_mut(); }
    let conn = unsafe { &*handle };
    let name = unsafe { std::ffi::CStr::from_ptr(name) }.to_str().unwrap_or_default();
    match nb_block_on(conn.open_table(name).execute()) {
        Ok(t) => Box::into_raw(Box::new(t)),
        Err(_) => std::ptr::null_mut(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_name(handle: *const Table) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    to_c_string(unsafe { &*handle }.name())
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_count_rows(handle: *const Table) -> i64 {
    if handle.is_null() { return 0; }
    nb_block_on(unsafe { &*handle }.count_rows(None)).unwrap_or(0) as i64
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_schema(handle: *const Table) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    match nb_block_on(unsafe { &*handle }.schema()) {
        Ok(schema) => to_c_string(serde_json::json!(schema.fields().iter()
            .map(|f| serde_json::json!({"name": f.name(), "type": format!("{:?}", f.data_type())}))
            .collect::<Vec<_>>()).to_string()),
        Err(_) => std::ptr::null(),
    }
}

fn execute_query_batches(q: &Query) -> Result<Vec<RecordBatch>, ()> {
    let opts = crate::query::QueryExecutionOptions::default();
    let stream = nb_block_on(ExecutableQuery::execute_with_options(q, opts)).map_err(|_| ())?;
    nb_block_on(stream.try_collect::<Vec<RecordBatch>>()).map_err(|_| ())
}

fn execute_vector_batches(q: &VectorQuery) -> Result<Vec<RecordBatch>, ()> {
    let opts = crate::query::QueryExecutionOptions::default();
    let stream = nb_block_on(ExecutableQuery::execute_with_options(q, opts)).map_err(|_| ())?;
    nb_block_on(stream.try_collect::<Vec<RecordBatch>>()).map_err(|_| ())
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_to_arrow(handle: *const Table) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    match execute_query_batches(&unsafe { &*handle }.query()) {
        Ok(batches) => batches_to_json(&batches),
        Err(_) => std::ptr::null(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_add_json(
    handle: *const Table,
    batches_json: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || batches_json.is_null() { return -1; }
    let json_str = unsafe { std::ffi::CStr::from_ptr(batches_json) }.to_str().unwrap_or("[]");
    let (_, batches) = match json_to_batches(json_str) { Ok(v) => v, Err(_) => return -1 };
    match nb_block_on(unsafe { &*handle }.add(batches).execute()) {
        Ok(_) => 0,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_delete(handle: *const Table, predicate: *const std::ffi::c_char) -> i64 {
    if handle.is_null() || predicate.is_null() { return -1; }
    let pred = unsafe { std::ffi::CStr::from_ptr(predicate) }.to_str().unwrap_or_default();
    match nb_block_on(unsafe { &*handle }.delete(pred)) {
        Ok(_) => 0,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_search(handle: *const Table, vector_json: *const std::ffi::c_char) -> *mut VectorQuery {
    if handle.is_null() { return std::ptr::null_mut(); }
    let table = unsafe { &*handle };
    if !vector_json.is_null() {
        let v = unsafe { std::ffi::CStr::from_ptr(vector_json) }.to_str().unwrap_or_default();
        if let Ok(vec) = serde_json::from_str::<Vec<f32>>(v) {
            if let Ok(vq) = table.query().nearest_to(vec) {
                return Box::into_raw(Box::new(vq));
            }
        }
    }
    Box::into_raw(Box::new(table.query().into_vector()))
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_where(q: *mut VectorQuery, predicate: *const std::ffi::c_char) {
    if q.is_null() || predicate.is_null() { return; }
    let pred = unsafe { std::ffi::CStr::from_ptr(predicate) }.to_str().unwrap_or_default();
    unsafe { &mut *q }.mut_query().add_sql_filter(pred);
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_limit(q: *mut VectorQuery, limit: i64) {
    if q.is_null() || limit <= 0 { return; }
    unsafe { &mut *q }.mut_query().limit = Some(limit as usize);
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_select(q: *mut VectorQuery, columns_json: *const std::ffi::c_char) {
    if q.is_null() || columns_json.is_null() { return; }
    if let Ok(cols) = serde_json::from_str::<Vec<String>>(unsafe { std::ffi::CStr::from_ptr(columns_json) }.to_str().unwrap_or("[]")) {
        unsafe { &mut *q }.mut_query().select = crate::query::Select::columns(&cols);
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_to_arrow(q: *const VectorQuery) -> *const std::ffi::c_char {
    if q.is_null() { return std::ptr::null(); }
    match execute_vector_batches(unsafe { &*q }) {
        Ok(batches) => batches_to_json(&batches),
        Err(_) => std::ptr::null(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_delete(handle: *mut Connection) {
    if !handle.is_null() { unsafe { drop(Box::from_raw(handle)) }; }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_close(handle: *mut Table) {
    if !handle.is_null() { unsafe { drop(Box::from_raw(handle)) }; }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_delete(q: *mut VectorQuery) {
    if !q.is_null() { unsafe { drop(Box::from_raw(q)) }; }
}
