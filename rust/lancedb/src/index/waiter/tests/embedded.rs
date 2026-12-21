// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{ArrayRef, LargeStringArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::ReadParams;
use lance::io::{ObjectStoreParams, WrappingObjectStore};
use object_store::ObjectStore;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use tokio::time::Instant;

use crate::connect;
use crate::index::{Index, scalar::BTreeIndexBuilder};

const COLUMN_COUNT: usize = 8;
const STORE_DELAY: Duration = Duration::from_millis(25);

type DelayedStore = ThrottledStore<Arc<dyn ObjectStore>>;

#[derive(Debug, Default)]
struct ThrottlingWrapper {
    stores: Mutex<Vec<Arc<DelayedStore>>>,
}

impl ThrottlingWrapper {
    fn set_delay(&self, delay: Duration) {
        let stores = self.stores.lock().unwrap();
        for store in stores.iter() {
            store.config_mut(|cfg| {
                cfg.wait_list_per_call = delay;
                cfg.wait_list_with_delimiter_per_call = delay;
                cfg.wait_get_per_call = delay;
            });
        }
    }

    fn store_count(&self) -> usize {
        self.stores.lock().unwrap().len()
    }
}

impl WrappingObjectStore for ThrottlingWrapper {
    fn wrap(&self, _store_prefix: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let throttled = Arc::new(ThrottledStore::new(inner, ThrottleConfig::default()));
        self.stores.lock().unwrap().push(Arc::clone(&throttled));
        throttled
    }

    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        _original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        None
    }
}

#[tokio::test(start_paused = true)]
async fn embedded_wait_for_index_overlaps_strong_consistency_stats_reads() {
    let uri = format!("shared-memory://waiter-embedded-{}", uuid::Uuid::new_v4());
    let setup_conn = connect(&uri).execute().await.unwrap();

    let col_names: Vec<String> = (0..COLUMN_COUNT).map(|i| format!("c{i}")).collect();
    let idx_names: Vec<String> = col_names.iter().map(|c| format!("{c}_idx")).collect();
    let idx_refs: Vec<&str> = idx_names.iter().map(String::as_str).collect();

    let fields: Vec<Field> = col_names
        .iter()
        .map(|name| Field::new(name, DataType::LargeUtf8, true))
        .collect();
    let values: Vec<ArrayRef> = (0..COLUMN_COUNT)
        .map(|_| {
            Arc::new(LargeStringArray::from(vec![
                Some("alpha"),
                None,
                Some("omega"),
                Some("alpha"),
            ])) as ArrayRef
        })
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), values).unwrap();

    let table = setup_conn
        .create_table("embedded_wait_test", batch)
        .execute()
        .await
        .unwrap();
    for col in &col_names {
        table
            .create_index(&[col.as_str()], Index::BTree(BTreeIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
    }

    let control_conn = connect(&uri)
        .read_consistency_interval(Duration::ZERO)
        .execute()
        .await
        .unwrap();
    let control_table = control_conn
        .open_table("embedded_wait_test")
        .execute()
        .await
        .unwrap();

    let wrapper = Arc::new(ThrottlingWrapper::default());
    let read_params = ReadParams {
        store_options: Some(ObjectStoreParams {
            object_store_wrapper: Some(wrapper.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let throttled_conn = connect(&uri)
        .read_consistency_interval(Duration::ZERO)
        .execute()
        .await
        .unwrap();
    let throttled_table = throttled_conn
        .open_table("embedded_wait_test")
        .lance_read_params(read_params)
        .execute()
        .await
        .unwrap();

    assert!(
        wrapper.store_count() > 0,
        "expected throttling wrapper to observe the object store"
    );
    // Warm up the session metadata cache so list_elapsed, serial_stats_elapsed,
    // and wait_for_index all measure the same warm-cache path.
    let warmup_indices = throttled_table.list_indices().await.unwrap();
    assert_eq!(warmup_indices.len(), COLUMN_COUNT);
    wrapper.set_delay(STORE_DELAY);

    // Control handle without injected store delay.
    let control_list_start = Instant::now();
    let control_indices = control_table.list_indices().await.unwrap();
    let control_list_elapsed = control_list_start.elapsed();
    assert_eq!(control_indices.len(), COLUMN_COUNT);
    let mut control_stats_elapsed = Vec::with_capacity(COLUMN_COUNT);
    for name in &idx_refs {
        let start = Instant::now();
        let stats = control_table.index_stats(name).await.unwrap().unwrap();
        assert_eq!(stats.num_unindexed_rows, 0);
        control_stats_elapsed.push(start.elapsed());
    }

    // Calibrate list and each individual stats read on the throttled strong handle.
    let list_start = Instant::now();
    let throttled_indices = throttled_table.list_indices().await.unwrap();
    let list_elapsed = list_start.elapsed();
    assert_eq!(throttled_indices.len(), COLUMN_COUNT);
    assert!(
        list_elapsed > control_list_elapsed,
        "expected list_indices to observe injected store delay: list={list_elapsed:?}, control={control_list_elapsed:?}"
    );

    let mut serial_stats_elapsed = Duration::ZERO;
    for (idx, name) in idx_refs.iter().enumerate() {
        let start = Instant::now();
        let stats = throttled_table.index_stats(name).await.unwrap().unwrap();
        let elapsed = start.elapsed();
        assert_eq!(stats.num_unindexed_rows, 0);
        assert!(
            elapsed > control_stats_elapsed[idx],
            "expected index_stats({name}) to observe injected store delay: throttled={elapsed:?}, control={:?}",
            control_stats_elapsed[idx]
        );
        serial_stats_elapsed += elapsed;
    }

    // Compare public wait_for_index against calibrated list + serial stats timing.
    let wait_start = Instant::now();
    throttled_table
        .wait_for_index(&idx_refs, Duration::from_secs(60))
        .await
        .unwrap();
    let wait_elapsed = wait_start.elapsed();
    assert!(
        wait_elapsed > list_elapsed,
        "expected wait_for_index to include stats I/O beyond listing: wait={wait_elapsed:?}, list={list_elapsed:?}"
    );
    let wait_stats_elapsed = wait_elapsed - list_elapsed;
    assert!(
        wait_stats_elapsed * 2 <= serial_stats_elapsed,
        "expected concurrent stats portion <= half of serial ({serial_stats_elapsed:?}), got {wait_stats_elapsed:?} (wait={wait_elapsed:?}, list={list_elapsed:?})"
    );
}
