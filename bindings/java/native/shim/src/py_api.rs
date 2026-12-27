// High-level Python-compatible LanceDB entry points (mirrors lancedb.connect,
// Connection.create_table / open_table, Table.search, Query.where / limit / to_arrow).
use std::sync::Arc;
use std::collections::HashMap;
use arrow_array::{RecordBatch, cast::AsArray, Array};
use arrow_schema::SchemaRef;
use futures::TryStreamExt;
use crate::{Connection, Table, query::{ExecutableQuery, HasQuery, Query, QueryBase, VectorQuery}};
use crate::index::{Index, IndexType};
use crate::index::scalar::FtsIndexBuilder;
use crate::index::vector::{
    IvfFlatIndexBuilder, IvfPqIndexBuilder, IvfSqIndexBuilder, IvfRqIndexBuilder,
    IvfHnswPqIndexBuilder, IvfHnswSqIndexBuilder, IvfHnswFlatIndexBuilder,
};
use crate::DistanceType;

fn json_value_at(col: &dyn arrow_array::Array, row: usize) -> serde_json::Value {
    use arrow_array::cast::AsArray;
    match col.data_type() {
        arrow_schema::DataType::Int64 => serde_json::json!(col.as_primitive::<arrow_array::types::Int64Type>().value(row)),
        arrow_schema::DataType::Int32 => serde_json::json!(col.as_primitive::<arrow_array::types::Int32Type>().value(row)),
        arrow_schema::DataType::Float32 => serde_json::json!(col.as_primitive::<arrow_array::types::Float32Type>().value(row)),
        arrow_schema::DataType::Float64 => serde_json::json!(col.as_primitive::<arrow_array::types::Float64Type>().value(row)),
        arrow_schema::DataType::Utf8 => serde_json::json!(col.as_string::<i32>().value(row)),
        arrow_schema::DataType::Boolean => serde_json::json!(col.as_boolean().value(row)),
        _ => serde_json::Value::Null,
    }
}

fn parse_distance(s: &str) -> DistanceType {
    match s.to_lowercase().as_str() {
        "cosine" => DistanceType::Cosine,
        "dot" => DistanceType::Dot,
        "hamming" => DistanceType::Hamming,
        _ => DistanceType::L2,
    }
}

fn build_index(cfg: &serde_json::Value) -> Index {
    let kind = cfg.get("index_type").and_then(|v| v.as_str()).unwrap_or("AUTO").to_uppercase();
    let metric = parse_distance(cfg.get("metric").and_then(|v| v.as_str()).unwrap_or("l2"));
    let partitions = cfg.get("num_partitions").and_then(|v| v.as_u64()).map(|x| x as usize);
    let sub_vectors = cfg.get("num_sub_vectors").and_then(|v| v.as_u64()).map(|x| x as usize);
    let num_bits = cfg.get("num_bits").and_then(|v| v.as_u64()).map(|x| x as u32);
    let m = cfg.get("m").and_then(|v| v.as_u64()).map(|x| x as usize);
    let ef = cfg.get("ef_construction").and_then(|v| v.as_u64()).map(|x| x as usize);
    match kind.as_str() {
        "BTREE" | "SCALAR_BTREE" => Index::BTree(Default::default()),
        "BITMAP" => Index::Bitmap(Default::default()),
        "LABEL_LIST" | "LABELLIST" => Index::LabelList(Default::default()),
        "ZONEMAP" | "ZONE_MAP" => Index::ZoneMap(Default::default()),
        "FTS" | "INVERTED" => Index::FTS(FtsIndexBuilder::default()),
        "IVF_FLAT" => {
            let mut b = IvfFlatIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            Index::IvfFlat(b)
        }
        "IVF_PQ" => {
            let mut b = IvfPqIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            if let Some(v) = sub_vectors { b = b.num_sub_vectors(v as u32); }
            if let Some(v) = num_bits { b = b.num_bits(v); }
            Index::IvfPq(b)
        }
        "IVF_SQ" => {
            let mut b = IvfSqIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            Index::IvfSq(b)
        }
        "IVF_RQ" => {
            let mut b = IvfRqIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            if let Some(v) = num_bits { b = b.num_bits(v); }
            Index::IvfRq(b)
        }
        "IVF_HNSW_PQ" | "HNSW_PQ" => {
            let mut b = IvfHnswPqIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            if let Some(v) = sub_vectors { b = b.num_sub_vectors(v as u32); }
            if let Some(v) = m { b = b.num_edges(v as u32); }
            if let Some(v) = ef { b = b.ef_construction(v as u32); }
            Index::IvfHnswPq(b)
        }
        "IVF_HNSW_SQ" | "HNSW_SQ" => {
            let mut b = IvfHnswSqIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            if let Some(v) = m { b = b.num_edges(v as u32); }
            if let Some(v) = ef { b = b.ef_construction(v as u32); }
            Index::IvfHnswSq(b)
        }
        "IVF_HNSW_FLAT" | "HNSW_FLAT" => {
            let mut b = IvfHnswFlatIndexBuilder::default().distance_type(metric);
            if let Some(v) = partitions { b = b.num_partitions(v as u32); }
            if let Some(v) = m { b = b.num_edges(v as u32); }
            if let Some(v) = ef { b = b.ef_construction(v as u32); }
            Index::IvfHnswFlat(b)
        }
        other => {
            if let Ok(t) = other.parse::<IndexType>() {
                match t {
                    IndexType::Unknown => Index::Auto,
                    IndexType::BTree => Index::BTree(Default::default()),
                    IndexType::Bitmap => Index::Bitmap(Default::default()),
                    _ => Index::Auto,
                }
            } else { Index::Auto }
        }
    }
}

fn nb_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

fn nb_block_on<F: std::future::Future>(f: F) -> F::Output {
    nb_runtime().block_on(f)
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
            serde_json::Value::Null => arrow_schema::DataType::Utf8,
            serde_json::Value::Number(n) if n.is_f64() => arrow_schema::DataType::Float64,
            serde_json::Value::Number(_) => arrow_schema::DataType::Int64,
            serde_json::Value::Bool(_) => arrow_schema::DataType::Boolean,
            serde_json::Value::Object(obj) => arrow_schema::DataType::Struct(
                obj.iter().map(|(k, v)| arrow_schema::Field::new(
                    k, infer_json_type(v), true,
                )).collect::<Vec<_>>().into(),
            ),
            serde_json::Value::Array(arr) => {
                if arr.iter().all(|x| x.is_number()) {
                    arrow_schema::DataType::FixedSizeList(
                        Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, true)),
                        arr.len() as i32,
                    )
                } else if arr.iter().all(|x| x.is_string()) {
                    arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                        "item", arrow_schema::DataType::Utf8, true,
                    )))
                } else if arr.iter().all(|x| x.is_object()) {
                    let mut fields: Vec<arrow_schema::Field> = Vec::new();
                    for item in arr.iter().filter_map(|x| x.as_object()) {
                        for (k, v) in item {
                            if !fields.iter().any(|f| f.name() == k) {
                                fields.push(arrow_schema::Field::new(k, infer_json_type(v), true));
                            }
                        }
                    }
                    arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                        "item", arrow_schema::DataType::Struct(fields.into()), true,
                    )))
                } else {
                    arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new(
                        "item", arrow_schema::DataType::Utf8, true,
                    )))
                }
            }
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
        build_json_array(field.data_type(), vals)
    }).collect::<Result<Vec<_>, ()>>()?;
    let batch = RecordBatch::try_new(schema.clone(), arrays).map_err(|_| ())?;
    Ok((schema, vec![batch]))
}

fn infer_json_type(v: &serde_json::Value) -> arrow_schema::DataType {
    match v {
        serde_json::Value::Null => arrow_schema::DataType::Utf8,
        serde_json::Value::Bool(_) => arrow_schema::DataType::Boolean,
        serde_json::Value::Number(n) if n.is_f64() => arrow_schema::DataType::Float64,
        serde_json::Value::Number(_) => arrow_schema::DataType::Int64,
        serde_json::Value::String(_) => arrow_schema::DataType::Utf8,
        serde_json::Value::Array(arr) => {
            let item = arr.first().map(infer_json_type).unwrap_or(arrow_schema::DataType::Utf8);
            arrow_schema::DataType::List(Arc::new(arrow_schema::Field::new("item", item, true)))
        }
        serde_json::Value::Object(obj) => arrow_schema::DataType::Struct(
            obj.iter().map(|(k, x)| arrow_schema::Field::new(k, infer_json_type(x), true)).collect::<Vec<_>>().into(),
        ),
    }
}

fn build_json_array(dt: &arrow_schema::DataType, vals: &[serde_json::Value]) -> Result<Arc<dyn arrow_array::Array>, ()> {
        match dt {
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
                let mut flat: Vec<Option<f32>> = Vec::with_capacity(vals.len() * dim);
                let mut validity = Vec::with_capacity(vals.len());
                for v in vals {
                    match v.as_array() {
                        Some(vec) => {
                            validity.push(true);
                            for d in 0..dim { flat.push(vec.get(d).and_then(|x| x.as_f64()).map(|x| x as f32)); }
                        }
                        None => {
                            validity.push(false);
                            for _ in 0..dim { flat.push(None); }
                        }
                    }
                }
                let values = Arc::new(arrow_array::Float32Array::from(flat)) as Arc<dyn arrow_array::Array>;
                Ok(Arc::new(arrow_array::FixedSizeListArray::try_new(
                    Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, true)),
                    dim as i32, values, Some(arrow_buffer::NullBuffer::from(validity)),
                ).map_err(|_| ())?))
            }
            arrow_schema::DataType::List(item_field) => {
                match item_field.data_type() {
                    arrow_schema::DataType::Utf8 => {
                        let mut offsets = vec![0i32];
                        let mut flat: Vec<Option<String>> = Vec::new();
                        let mut nulls = Vec::with_capacity(vals.len());
                        for v in vals {
                            match v.as_array() {
                                Some(arr) => {
                                    nulls.push(true);
                                    for x in arr { flat.push(x.as_str().map(str::to_string)); }
                                }
                                None => nulls.push(false),
                            }
                            offsets.push(flat.len() as i32);
                        }
                        let values = Arc::new(arrow_array::StringArray::from(flat));
                        Ok(Arc::new(arrow_array::ListArray::try_new(
                            item_field.clone(), arrow_buffer::OffsetBuffer::new(offsets.into()),
                            values, Some(arrow_buffer::NullBuffer::from(nulls)),
                        ).map_err(|_| ())?))
                    }
                    arrow_schema::DataType::Struct(fields) => {
                        let mut child_cols: Vec<Vec<serde_json::Value>> = fields.iter().map(|_| Vec::new()).collect();
                        let mut offsets = vec![0i32];
                        let mut nulls = Vec::with_capacity(vals.len());
                        for v in vals {
                            match v.as_array() {
                                Some(arr) => {
                                    nulls.push(true);
                                    for x in arr {
                                        let obj = x.as_object();
                                        for (i, f) in fields.iter().enumerate() {
                                            child_cols[i].push(obj.and_then(|o| o.get(f.name())).cloned().unwrap_or(serde_json::Value::Null));
                                        }
                                    }
                                }
                                None => nulls.push(false),
                            }
                            offsets.push(child_cols.first().map(|c| c.len()).unwrap_or(0) as i32);
                        }
                        let child_arrays: Vec<Arc<dyn arrow_array::Array>> = fields.iter().enumerate().map(|(i, f)| {
                            build_json_array(f.data_type(), &child_cols[i])
                        }).collect::<Result<Vec<_>, ()>>()?;
                        let count = child_cols.first().map(|c| c.len()).unwrap_or(0);
                        let struct_arr = arrow_array::StructArray::try_new(fields.clone(), child_arrays, None).map_err(|_| ())?;
                        Ok(Arc::new(arrow_array::ListArray::try_new(
                            item_field.clone(), arrow_buffer::OffsetBuffer::new(offsets.into()),
                            Arc::new(struct_arr), Some(arrow_buffer::NullBuffer::from(nulls)),
                        ).map_err(|_| ())?))
                    }
                    _ => Ok(Arc::new(arrow_array::ListArray::new(
                        item_field.clone(), arrow_buffer::OffsetBuffer::new(vec![0].into()),
                        Arc::new(arrow_array::StringArray::from(Vec::<Option<String>>::new())), None,
                    ))),
                }
            }
            arrow_schema::DataType::Struct(fields) => {
                let mut child_cols: Vec<Vec<serde_json::Value>> = fields.iter().map(|_| Vec::new()).collect();
                let mut nulls = Vec::with_capacity(vals.len());
                for v in vals {
                    match v.as_object() {
                        Some(obj) => {
                            nulls.push(true);
                            for (i, f) in fields.iter().enumerate() {
                                child_cols[i].push(obj.get(f.name()).cloned().unwrap_or(serde_json::Value::Null));
                            }
                        }
                        None => {
                            nulls.push(false);
                            for col in &mut child_cols { col.push(serde_json::Value::Null); }
                        }
                    }
                }
                let child_arrays: Vec<Arc<dyn arrow_array::Array>> = fields.iter().enumerate().map(|(i, f)| {
                    build_json_array(f.data_type(), &child_cols[i])
                }).collect::<Result<Vec<_>, ()>>()?;
                Ok(Arc::new(arrow_array::StructArray::try_new(
                    fields.clone(), child_arrays, Some(arrow_buffer::NullBuffer::from(nulls)),
                ).map_err(|_| ())?))
            }
            _ => Ok(Arc::new(arrow_array::StringArray::from(
                vals.iter().map(|v| v.as_str().map(str::to_string)).collect::<Vec<_>>()
            ))),
        }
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
                arrow_schema::DataType::List(item_field) => match item_field.data_type() {
                    arrow_schema::DataType::Utf8 => {
                        let list = col.as_list::<i32>();
                        let strs = list.values().as_string::<i32>();
                        (0..col.len()).map(|r| {
                            if list.is_null(r) { return serde_json::Value::Null; }
                            let start = list.value_offsets()[r] as usize;
                            let end = list.value_offsets()[r + 1] as usize;
                            serde_json::json!((start..end).map(|i| strs.value(i)).collect::<Vec<_>>())
                        }).collect()
                    }
                    arrow_schema::DataType::Struct(_) => {
                        let list = col.as_list::<i32>();
                        let st = list.values().as_struct();
                        (0..col.len()).map(|r| {
                            if list.is_null(r) { return serde_json::Value::Null; }
                            let start = list.value_offsets()[r] as usize;
                            let end = list.value_offsets()[r + 1] as usize;
                            let fields = st.fields();
                            serde_json::json!((start..end).map(|i| {
                                let mut m = serde_json::Map::new();
                                for (fi, f) in fields.iter().enumerate() {
                                    m.insert(f.name().clone(), json_value_at(st.column(fi).as_ref(), i));
                                }
                                serde_json::Value::Object(m)
                            }).collect::<Vec<_>>())
                        }).collect()
                    }
                    _ => (0..col.len()).map(|_| serde_json::Value::Null).collect(),
                },
                arrow_schema::DataType::Struct(fields) => {
                    let st = col.as_struct();
                    (0..col.len()).map(|r| {
                        if st.is_null(r) { return serde_json::Value::Null; }
                        let mut m = serde_json::Map::new();
                        for (i, f) in fields.iter().enumerate() {
                            m.insert(f.name().clone(), json_value_at(st.column(i).as_ref(), r));
                        }
                        serde_json::Value::Object(m)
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
    let conn = crate::connect(uri).manifest_enabled(true);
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
    let id = q as u64;
    let mut map = plain_query_map().lock().unwrap();
    if let Some(base) = map.get_mut(&id) {
        base.mut_query().limit = Some(limit as usize);
    } else {
        unsafe { &mut *q }.mut_query().limit = Some(limit as usize);
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_select(q: *mut VectorQuery, columns_json: *const std::ffi::c_char) {
    if q.is_null() || columns_json.is_null() { return; }
    if let Ok(cols) = serde_json::from_str::<Vec<String>>(unsafe { std::ffi::CStr::from_ptr(columns_json) }.to_str().unwrap_or("[]")) {
        unsafe { &mut *q }.mut_query().select = crate::query::Select::columns(&cols);
    }
}

// Handle table for plain `Query` handles (used for Python-compatible pure-FTS
// search where a VectorQuery hybrid leg would require a nonexistent `_distance`).
static PLAIN_QUERIES: std::sync::OnceLock<std::sync::Mutex<HashMap<u64, Query>>> =
    std::sync::OnceLock::new();

fn plain_query_map() -> &'static std::sync::Mutex<HashMap<u64, Query>> {
    PLAIN_QUERIES.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn insert_plain_query(id: u64, q: Query) {
    plain_query_map().lock().unwrap().insert(id, q);
}

fn execute_plain_batches(id: i64) -> Result<Vec<RecordBatch>, ()> {
    let q = plain_query_map().lock().unwrap().get(&(id as u64)).cloned().ok_or(())?;
    let opts = crate::query::QueryExecutionOptions::default();
    let stream = nb_block_on(ExecutableQuery::execute_with_options(&q, opts)).map_err(|_| ())?;
    nb_block_on(stream.try_collect::<Vec<RecordBatch>>()).map_err(|_| ())
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_to_arrow(q: *const VectorQuery) -> *const std::ffi::c_char {
    if q.is_null() { return std::ptr::null(); }
    let id = q as u64;
    if plain_query_map().lock().unwrap().contains_key(&id) {
        return match execute_plain_batches(id as i64) {
            Ok(batches) => batches_to_json(&batches),
            Err(_) => std::ptr::null(),
        };
    }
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
    if q.is_null() { return; }
    plain_query_map().lock().unwrap().remove(&(q as u64));
    unsafe { drop(Box::from_raw(q)) };
}


#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_add_count(handle: *const Table, batches_json: *const std::ffi::c_char) -> i64 {
    if handle.is_null() || batches_json.is_null() { return -1; }
    let json_str = unsafe { std::ffi::CStr::from_ptr(batches_json) }.to_str().unwrap_or("[]");
    let (_, batches) = match json_to_batches(json_str) { Ok(v) => v, Err(_) => return -1 };
    match nb_block_on(unsafe { &*handle }.add(batches).execute()) {
        Ok(r) => r.version as i64,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_delete_count(handle: *const Table, predicate: *const std::ffi::c_char) -> i64 {
    if handle.is_null() || predicate.is_null() { return -1; }
    let pred = unsafe { std::ffi::CStr::from_ptr(predicate) }.to_str().unwrap_or_default();
    match nb_block_on(unsafe { &*handle }.delete(pred)) {
        Ok(r) => r.num_deleted_rows as i64,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_update(
    handle: *const Table,
    predicate: *const std::ffi::c_char,
    updates_json: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || updates_json.is_null() { return -1; }
    let updates: serde_json::Value = match unsafe { std::ffi::CStr::from_ptr(updates_json) }.to_str()
        .ok().and_then(|s| serde_json::from_str(s).ok()) { Some(v) => v, None => return -1 };
    let obj = match updates.as_object() { Some(o) => o, None => return -1 };
    let mut builder = unsafe { &*handle }.update();
    if !predicate.is_null() {
        let pred = unsafe { std::ffi::CStr::from_ptr(predicate) }.to_str().unwrap_or_default();
        if !pred.is_empty() { builder = builder.only_if(pred); }
    }
    for (col, expr) in obj {
        let value = match expr {
            serde_json::Value::String(s) => s.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        };
        builder = builder.column(col, value);
    }
    match nb_block_on(builder.execute()) {
        Ok(r) => r.rows_updated as i64,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_create_index(
    handle: *const Table,
    column: *const std::ffi::c_char,
    cfg_json: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || column.is_null() { return -1; }
    let col = unsafe { std::ffi::CStr::from_ptr(column) }.to_str().unwrap_or_default();
    let cfg: serde_json::Value = if cfg_json.is_null() { serde_json::json!({}) } else {
        unsafe { std::ffi::CStr::from_ptr(cfg_json) }.to_str().ok()
            .and_then(|s| serde_json::from_str(s).ok()).unwrap_or(serde_json::json!({}))
    };
    // Python's create_index(column) / create_fts_index() defaults to FTS for
    // string columns and vector AUTO for vector columns; only BTREE/BITMAP etc.
    // are requested via explicit index_type in the parity scenarios.
    let idx = if cfg.get("index_type").is_none() {
        match nb_block_on(unsafe { &*handle }.schema()) {
            Ok(schema) => match schema.field_with_name(col).map(|f| f.data_type().clone()) {
                Ok(arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8) => {
                    Index::FTS(FtsIndexBuilder::default())
                }
                _ => Index::Auto,
            },
            Err(_) => build_index(&cfg),
        }
    } else {
        build_index(&cfg)
    };
    let mut op = unsafe { &*handle }.create_index(&[col], idx);
    if let Some(v) = cfg.get("replace").and_then(|x| x.as_bool()) { op = op.replace(v); }
    if let Some(v) = cfg.get("exist_ok").and_then(|x| x.as_bool()) { op = op.exist_ok(v); }
    match nb_block_on(op.execute()) { Ok(_) => 0, Err(_) => -1 }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_list_indices(handle: *const Table) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    match nb_block_on(unsafe { &*handle }.list_indices()) {
        Ok(indices) => {
            let out: Vec<serde_json::Value> = indices.iter().map(|idx| serde_json::json!({
                "name": idx.name,
                "index_type": idx.index_type.to_string(),
                "columns": idx.columns,
                "num_indexed_rows": idx.num_indexed_rows,
                "num_unindexed_rows": idx.num_unindexed_rows,
            })).collect();
            to_c_string(serde_json::to_string(&out).unwrap_or_else(|_| "[]".to_string()))
        }
        Err(_) => std::ptr::null(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_merge_insert(
    handle: *const Table,
    on: *const std::ffi::c_char,
    rows_json: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || on.is_null() || rows_json.is_null() { return -1; }
    let on_col = unsafe { std::ffi::CStr::from_ptr(on) }.to_str().unwrap_or_default();
    let json_str = unsafe { std::ffi::CStr::from_ptr(rows_json) }.to_str().unwrap_or("[]");
    let (_, batches) = match json_to_batches(json_str) { Ok(v) => v, Err(_) => return -1 };
    let mut builder = unsafe { &*handle }.merge_insert(&[on_col]);
    builder.when_matched_update_all(None).when_not_matched_insert_all();
    match nb_block_on(builder.execute(batches)) {
        Ok(r) => (r.num_inserted_rows + r.num_updated_rows) as i64,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_version(handle: *const Table) -> i64 {
    if handle.is_null() { return -1; }
    match nb_block_on(unsafe { &*handle }.version()) {
        Ok(v) => v as i64,
        Err(_) => -1,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_restore(handle: *const Table, version: i64) -> i64 {
    if handle.is_null() || version < 0 { return -1; }
    let t = unsafe { &*handle };
    if nb_block_on(t.checkout(version as u64)).is_err() { return -1; }
    match nb_block_on(t.restore()) { Ok(_) => 0, Err(_) => -1 }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_table_add_columns(
    handle: *const Table,
    definitions_json: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || definitions_json.is_null() { return -1; }
    let defs: Vec<(String, String)> = match unsafe { std::ffi::CStr::from_ptr(definitions_json) }.to_str()
        .ok().and_then(|s| serde_json::from_str(s).ok()) { Some(v) => v, None => return -1 };
    let op = unsafe { &*handle }.add_columns()
        .transform(lance::dataset::NewColumnTransform::SqlExpressions(defs));
    match nb_block_on(op.execute()) { Ok(_) => 0, Err(_) => -1 }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_offset(q: *mut VectorQuery, offset: i64) {
    if q.is_null() || offset < 0 { return; }
    unsafe { &mut *q }.mut_query().offset = Some(offset as usize);
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_fts(q: *mut VectorQuery, text: *const std::ffi::c_char, columns_json: *const std::ffi::c_char) {
    if q.is_null() || text.is_null() { return; }
    let terms = unsafe { std::ffi::CStr::from_ptr(text) }.to_str().unwrap_or_default().to_string();
    // Match Python's LanceFtsQueryBuilder: a quoted string is a PhraseQuery;
    // unquoted multi-term text uses the And operator by default.
    let fts_query: crate::index::scalar::FtsQuery = if terms.len() >= 2
        && terms.starts_with('"') && terms.ends_with('"') {
        crate::index::scalar::PhraseQuery::new(terms[1..terms.len()-1].to_string()).into()
    } else {
        crate::index::scalar::MatchQuery::new(terms.clone())
            .with_operator(crate::index::scalar::Operator::Or)
            .into()
    };
    let mut fts = crate::index::scalar::FullTextSearchQuery::new_query(fts_query);
    if !columns_json.is_null() {
        if let Ok(cols) = serde_json::from_str::<Vec<String>>(unsafe { std::ffi::CStr::from_ptr(columns_json) }.to_str().unwrap_or("[]")) {
            if let Ok(bound) = fts.clone().with_columns(&cols) {
                fts = bound;
            }
        }
    }
    // Python's `search(text, query_type="fts")` builds a plain FTS Query
    // (no vector leg). The Rust `VectorQuery` hybrid executor requires a
    // `_distance` column on its vector leg, so rebuild the query handle as a
    // plain `Query` carrying the FTS request and transfer ownership back.
    let mut base = unsafe { &*q }.clone().into_plain();
    if base.mut_query().limit.is_none() {
        base.mut_query().limit = Some(10);
    }
    // Match Python's FTSQuery.fts_query_for_execution + inner_execute_with_options:
    // FTS's own `limit` is set to the query's top-k, ranked by BM25 on row IDs.
    // Canonicalize to the explicit 10-row page so `_score DESC, _rowid ASC` is
    // applied after the union of indexed and flat-tail hits.
    fts.limit = base.mut_query().limit.map(|v| v as i64);
    base.mut_query().full_text_search = Some(fts);
    base.mut_query().prefilter = true;
    base.mut_query().ordered_results = true;
    insert_plain_query(q as u64, base);
    // Keep the original opaque handle value alive so Java's Query.close() can
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_query_distance_metric(q: *mut VectorQuery, metric: *const std::ffi::c_char) {
    if q.is_null() || metric.is_null() { return; }
    let m = unsafe { std::ffi::CStr::from_ptr(metric) }.to_str().unwrap_or("l2");
    let vq = unsafe { &mut *q };
    *vq = vq.clone().distance_type(parse_distance(m));
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_create_namespace(handle: *const Connection, path: *const std::ffi::c_char) -> i64 {
    if handle.is_null() || path.is_null() { return -1; }
    let name = unsafe { std::ffi::CStr::from_ptr(path) }.to_str().unwrap_or_default();
    if name.is_empty() { return -1; }
    use lance_namespace::models::CreateNamespaceRequest;
    let req = CreateNamespaceRequest { id: Some(vec![name.to_string()]), ..Default::default() };
    match nb_block_on(unsafe { &*handle }.create_namespace(req)) { Ok(_) => 0, Err(_) => -1 }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_list_namespaces(handle: *const Connection) -> *const std::ffi::c_char {
    if handle.is_null() { return std::ptr::null(); }
    use lance_namespace::models::ListNamespacesRequest;
    let conn = unsafe { &*handle };
    let mut items: Vec<String> = Vec::new();
    let mut page_token: Option<String> = None;
    loop {
        let req = ListNamespacesRequest {
            id: Some(vec![]),
            page_token,
            ..Default::default()
        };
        match nb_block_on(conn.database().list_namespaces(req)) {
            Ok(resp) => {
                items.extend(resp.namespaces);
                page_token = resp.page_token.filter(|t| !t.is_empty());
                if page_token.is_none() { break; }
            }
            Err(_) => break,
        }
    }
    to_c_string(serde_json::to_string(&items).unwrap_or_else(|_| "[]".to_string()))
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_drop_table(handle: *const Connection, name: *const std::ffi::c_char) -> i64 {
    if handle.is_null() || name.is_null() { return -1; }
    let name = unsafe { std::ffi::CStr::from_ptr(name) }.to_str().unwrap_or_default();
    match nb_block_on(unsafe { &*handle }.drop_table(name, &[])) { Ok(_) => 0, Err(_) => -1 }
}

#[unsafe(no_mangle)]
pub extern "C" fn nb_lancedb_py_connection_create_materialized_view(
    handle: *const Connection,
    name: *const std::ffi::c_char,
    query: *const std::ffi::c_char,
) -> i64 {
    if handle.is_null() || name.is_null() || query.is_null() { return -1; }
    let name = unsafe { std::ffi::CStr::from_ptr(name) }.to_str().unwrap_or_default();
    let query = unsafe { std::ffi::CStr::from_ptr(query) }.to_str().unwrap_or_default();
    match nb_block_on(unsafe { &*handle }.create_materialized_view_from_query(name, query).execute()) {
        Ok(_) => 0,
        Err(_) => -1,
    }
}
