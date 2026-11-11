// SPDX-License-Identifier: MIT OR Apache-2.0
//! Buffered database writer and rolling window query accounting.

use super::*;

struct SinkState {
    records: Vec<SensorRecord>,
    batch_count: usize,
}

pub(super) struct TpcxDatabaseSink {
    clients: Arc<[DatabaseClient]>,
    metrics: Arc<Mutex<Vec<DatabaseRunMetrics>>>,
    table_name: String,
    run_id: String,
    base_timestamp_ms: i64,
    batch_size: usize,
    query_every_batches: usize,
    state: Mutex<SinkState>,
}

impl TpcxDatabaseSink {
    pub(super) fn new(
        clients: Arc<[DatabaseClient]>,
        metrics: Arc<Mutex<Vec<DatabaseRunMetrics>>>,
        table_name: String,
        run_id: String,
        base_timestamp_ms: i64,
        batch_size: usize,
        query_every_batches: usize,
    ) -> Self {
        Self {
            clients,
            metrics,
            table_name,
            run_id,
            base_timestamp_ms,
            batch_size,
            query_every_batches,
            state: Mutex::new(SinkState {
                records: Vec::new(),
                batch_count: 0,
            }),
        }
    }

    fn flush(&self, state: &mut SinkState) -> Result<(), String> {
        if state.records.is_empty() {
            return Ok(());
        }
        let records = std::mem::take(&mut state.records);
        state.records = Vec::new();
        let capacity = records
            .len()
            .checked_mul(CSV_BYTES_PER_RECORD)
            .ok_or_else(|| "TPCx-IoT batch CSV size exceeds usize".to_owned())?;
        let mut csv = String::with_capacity(capacity);
        for record in &records {
            csv.push_str(&record.csv_row()?);
            csv.push('\n');
        }
        for (index, client) in self.clients.iter().enumerate() {
            client.append_rows(&self.table_name, &csv)?;
            let mut metrics = self
                .metrics
                .lock()
                .map_err(|_| "TPCx-IoT metrics lock was poisoned".to_owned())?;
            let endpoint = metrics
                .get_mut(index)
                .ok_or_else(|| "TPCx-IoT endpoint metrics are missing".to_owned())?;
            let record_count = u64::try_from(records.len())
                .map_err(|_| "TPCx-IoT batch size exceeds u64".to_owned())?;
            endpoint.records_written = endpoint
                .records_written
                .checked_add(record_count)
                .ok_or_else(|| "TPCx-IoT write count exceeds u64".to_owned())?;
        }
        state.batch_count = state
            .batch_count
            .checked_add(1)
            .ok_or_else(|| "TPCx-IoT batch count exceeds usize".to_owned())?;
        if state.batch_count % self.query_every_batches == 0 {
            self.run_two_window_queries()?;
        }
        Ok(())
    }

    fn run_two_window_queries(&self) -> Result<(), String> {
        for window_index in 0..2_i64 {
            let start_ms = self
                .base_timestamp_ms
                .checked_add(window_index * WINDOW_SIZE_MS)
                .ok_or_else(|| "query window start exceeds i64".to_owned())?;
            let end_ms = start_ms
                .checked_add(WINDOW_SIZE_MS)
                .ok_or_else(|| "query window end exceeds i64".to_owned())?;
            for (index, client) in self.clients.iter().enumerate() {
                let started = Instant::now();
                let aggregate =
                    client.query_window(&self.table_name, &self.run_id, start_ms, end_ms)?;
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                let mut metrics = self
                    .metrics
                    .lock()
                    .map_err(|_| "TPCx-IoT metrics lock was poisoned".to_owned())?;
                let endpoint = metrics
                    .get_mut(index)
                    .ok_or_else(|| "TPCx-IoT endpoint metrics are missing".to_owned())?;
                endpoint.window_queries = endpoint
                    .window_queries
                    .checked_add(1)
                    .ok_or_else(|| "TPCx-IoT query count exceeds u64".to_owned())?;
                endpoint.window_records_read = endpoint
                    .window_records_read
                    .checked_add(aggregate.rows)
                    .ok_or_else(|| "TPCx-IoT query row count exceeds u64".to_owned())?;
                endpoint.window_values_read += aggregate.value_sum;
                endpoint.max_query_latency_ms = endpoint.max_query_latency_ms.max(elapsed_ms);
            }
        }
        Ok(())
    }
}

impl SinkFunction<SensorRecord> for TpcxDatabaseSink {
    fn invoke(&self, record: &SensorRecord, _timestamp: Option<i64>) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "TPCx-IoT sink buffer lock was poisoned".to_owned())?;
        state.records.push(record.clone());
        if state.records.len() >= self.batch_size {
            self.flush(&mut state)?;
        }
        Ok(())
    }

    fn close(&self) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "TPCx-IoT sink buffer lock was poisoned".to_owned())?;
        self.flush(&mut state)?;
        self.run_two_window_queries()
    }
}
