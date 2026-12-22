//! Streaming Zstd-compressed Parquet writer tracking external probes, env, and phases.
//!
//! Finished row batches are handed to a background flush worker thread that serializes,
//! compresses, and writes them, keeping parquet IO off the simulation thread. The handoff
//! queue is bounded, so a lagging worker applies backpressure instead of growing memory.

mod io;
mod sample;
mod schema;

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::builder::{StringBuilder, UInt64Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use rand::RngCore;
use rand::rngs::OsRng;

use crate::engine::World;
use crate::harness::telemetry::TelemetryAggregates;

use io::{ONLINE_BATCH_ROWS, temp_sibling_path, timestamp_sibling_path, writer_properties};
use sample::{ProbeSample, RECOVERY_PROBE_ID, build_trace_sample, probe_from_view};
use schema::{SampleColumns, TraceSample};

/// Git commit hash embedded by `build.rs` when available.
pub const COMMIT: Option<&str> = option_env!("DST_COMMIT");

const INITIAL_BUILDER_CAP: usize = 2_048;

/// Pending batches the flush worker may lag behind by; a full queue applies
/// backpressure to the simulation thread instead of buffering unboundedly.
const FLUSH_CHANNEL_CAP: usize = 2;

/// Summary returned when [`ParquetWriter::finish`] closes the output Parquet file.
#[derive(Debug, Clone)]
pub struct TraceSummary {
    /// Destination path of the written `.parquet` file.
    pub path: PathBuf,
    /// Number of `"sample"` and `"event"` rows written by this writer.
    pub rows: u64,
    /// Compressed file size on disk in bytes.
    pub file_bytes: u64,
}

/// Streaming Zstd-compressed Parquet metrics writer.
pub struct ParquetWriter {
    path: PathBuf,
    write_path: PathBuf,
    run_id: String,
    env: String,
    schema: Arc<Schema>,
    worker: Option<FlushWorker>,
    finished: bool,
    rows: u64,
    buf_len: usize,
    run_id_col: StringBuilder,
    commit_col: StringBuilder,
    seed: UInt64Builder,
    env_col: StringBuilder,
    phase: StringBuilder,
    elapsed_ms: UInt64Builder,
    row_kind: StringBuilder,
    sample_cols: SampleColumns,
    event_kind: StringBuilder,
    event_target: StringBuilder,
    event_detail: StringBuilder,
}

impl ParquetWriter {
    /// Creates a streaming Zstd-compressed Parquet metrics writer at `path`.
    ///
    /// Writes stage into a sibling temp file renamed onto the target on [`Self::finish`].
    /// Every run owns exactly one file named `<stem>.<YYYYMMDD-HHMMSS>Z.<ext>` beside `path`
    /// (a `-2`, `-3`, ... counter guards same-second collisions), so existing traces are
    /// never read back or merged and the given path is only a naming template.
    pub fn create(path: impl AsRef<Path>) -> Result<Self, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .map_err(|e| format!("create metrics dir {}: {e}", parent.display()))?;
        }
        let now = SystemTime::now();
        let run_id = generate_run_id(now);
        let path = timestamp_sibling_path(&path, now);
        let schema = wide_schema();
        let write_path = temp_sibling_path(&path, "new");
        let props = writer_properties()?;
        let file = File::create(&write_path)
            .map_err(|e| format!("create metrics file {}: {e}", write_path.display()))?;
        let writer = match ArrowWriter::try_new(file, Arc::clone(&schema), Some(props)) {
            Ok(writer) => writer,
            Err(err) => {
                let _ = fs::remove_file(&write_path);
                return Err(format!("init parquet writer: {err}"));
            }
        };
        let cap = INITIAL_BUILDER_CAP;
        Ok(Self {
            path,
            write_path,
            run_id,
            env: String::new(),
            schema,
            worker: Some(FlushWorker::spawn(writer)),
            finished: false,
            rows: 0,
            buf_len: 0,
            run_id_col: StringBuilder::with_capacity(cap, cap * 36),
            commit_col: StringBuilder::with_capacity(cap, cap * 40),
            seed: UInt64Builder::with_capacity(cap),
            env_col: StringBuilder::with_capacity(cap, cap * 16),
            phase: StringBuilder::with_capacity(cap, cap * 16),
            elapsed_ms: UInt64Builder::with_capacity(cap),
            row_kind: StringBuilder::with_capacity(cap, cap * 8),
            sample_cols: SampleColumns::with_capacity(cap),
            event_kind: StringBuilder::with_capacity(cap, cap * 24),
            event_target: StringBuilder::with_capacity(cap, cap * 16),
            event_detail: StringBuilder::with_capacity(cap, cap * 64),
        })
    }

    /// Returns the target path this writer renames its staged file onto on finish.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Overrides the UUIDv7 `run_id` stamped onto every row written by this writer.
    pub fn with_run_id(mut self, run_id: impl Into<String>) -> Self {
        self.run_id = run_id.into();
        self
    }

    /// Returns the `run_id` stamped onto every row written by this writer.
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Resets per-run metadata (`env`) before starting a new run.
    pub fn begin_run(&mut self, env: impl Into<String>) {
        self.env = env.into();
    }

    /// Captures and appends a metric snapshot row (`row_kind = "sample"`) from `w` and the
    /// caller-side telemetry aggregation.
    pub(crate) fn record_state(
        &mut self,
        phase: &str,
        w: &World,
        aggregates: &TelemetryAggregates,
    ) -> Result<(), String> {
        let sample = build_trace_sample(w, aggregates);
        let recovery = w.viewer(RECOVERY_PROBE_ID).and_then(|v| {
            aggregates
                .live(RECOVERY_PROBE_ID)
                .map(|telemetry| probe_from_view(&v, telemetry))
        });
        self.append_sample(phase, &sample, recovery.as_ref())
    }

    /// Appends a discrete event row (`row_kind = "event"`).
    pub fn push_event(
        &mut self,
        seed: u64,
        phase: &str,
        elapsed_ms: u64,
        kind: &str,
        target: Option<&str>,
        detail: &str,
    ) -> Result<(), String> {
        self.append_row_header(seed, phase, elapsed_ms, "event");
        self.sample_cols.append_nulls();
        self.event_kind.append_value(kind);
        self.event_target.append_option(target);
        self.event_detail.append_value(detail);
        self.finish_row()
    }

    /// Flushes buffered rows to the background flush worker as one [`RecordBatch`].
    pub fn flush(&mut self) -> Result<(), String> {
        if let Some(worker) = self.worker.as_mut()
            && let Ok(err) = worker.err_rx.try_recv()
        {
            return Err(err);
        }
        if self.buf_len == 0 {
            return Ok(());
        }
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(self.run_id_col.finish()),
            Arc::new(self.commit_col.finish()),
            Arc::new(self.seed.finish()),
            Arc::new(self.env_col.finish()),
            Arc::new(self.phase.finish()),
            Arc::new(self.elapsed_ms.finish()),
            Arc::new(self.row_kind.finish()),
        ];
        self.sample_cols.finish_into(&mut cols);
        cols.push(Arc::new(self.event_kind.finish()));
        cols.push(Arc::new(self.event_target.finish()));
        cols.push(Arc::new(self.event_detail.finish()));
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), cols)
            .map_err(|e| format!("build trace record batch: {e}"))?;
        let rows = batch.num_rows() as u64;
        self.buf_len = 0;
        self.worker
            .as_mut()
            .expect("flush worker stays until finish/drop")
            .send_batch(batch)?;
        self.rows += rows;
        Ok(())
    }

    /// Flushes pending rows, closes the Parquet file on the flush worker, renames into place,
    /// and returns its summary.
    pub fn finish(mut self) -> Result<TraceSummary, String> {
        self.flush()?;
        self.worker
            .take()
            .expect("flush worker stays until finish")
            .close()?;
        fs::rename(&self.write_path, &self.path)
            .map_err(|err| format!("finalize trace {}: {err}", self.path.display()))?;
        self.finished = true;
        let file_bytes = fs::metadata(&self.path).map_or(0, |m| m.len());
        Ok(TraceSummary {
            path: self.path.clone(),
            rows: self.rows,
            file_bytes,
        })
    }

    fn append_row_header(&mut self, seed: u64, phase: &str, elapsed_ms: u64, row_kind: &str) {
        self.run_id_col.append_value(&self.run_id);
        self.commit_col.append_option(COMMIT);
        self.seed.append_value(seed);
        self.env_col.append_value(&self.env);
        self.phase.append_value(phase);
        self.elapsed_ms.append_value(elapsed_ms);
        self.row_kind.append_value(row_kind);
    }

    fn append_sample(
        &mut self,
        phase: &str,
        s: &TraceSample,
        recovery: Option<&ProbeSample>,
    ) -> Result<(), String> {
        self.append_row_header(s.seed, phase, s.elapsed_ms, "sample");
        self.sample_cols.append_sample(s, recovery);
        self.event_kind.append_null();
        self.event_target.append_null();
        self.event_detail.append_null();
        self.finish_row()
    }

    fn finish_row(&mut self) -> Result<(), String> {
        self.buf_len += 1;
        if self.buf_len >= ONLINE_BATCH_ROWS {
            self.flush()?;
        }
        Ok(())
    }
}

impl Drop for ParquetWriter {
    fn drop(&mut self) {
        if !self.finished {
            if let Some(worker) = self.worker.take() {
                worker.shutdown();
            }
            let _ = fs::remove_file(&self.write_path);
        }
    }
}

/// Message handed from the simulation thread to the background flush worker.
enum BatchMsg {
    Batch(RecordBatch),
    Close,
}

/// Background thread that serializes, compresses, and writes flushed batches to the
/// Parquet file, keeping parquet IO off the simulation thread.
struct FlushWorker {
    tx: Option<mpsc::SyncSender<BatchMsg>>,
    err_rx: mpsc::Receiver<String>,
    handle: Option<JoinHandle<Result<(), String>>>,
}

impl FlushWorker {
    /// Spawns the worker around `writer`. After a write error it records the error,
    /// notifies once, and keeps draining so `send` never blocks on a dead worker.
    fn spawn(writer: ArrowWriter<File>) -> Self {
        let (tx, rx) = mpsc::sync_channel(FLUSH_CHANNEL_CAP);
        let (err_tx, err_rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            let mut writer = writer;
            let mut err = None;
            loop {
                match rx.recv() {
                    Ok(BatchMsg::Batch(batch)) => {
                        if err.is_none()
                            && let Err(e) = writer.write(&batch)
                        {
                            let msg = format!("write parquet batch: {e}");
                            let _ = err_tx.send(msg.clone());
                            err = Some(msg);
                        }
                    }
                    Ok(BatchMsg::Close) => {
                        return match err {
                            Some(err) => Err(err),
                            None => writer
                                .close()
                                .map(|_| ())
                                .map_err(|e| format!("close parquet file: {e}")),
                        };
                    }
                    // Sender dropped without Close: the file is abandoned and removed by
                    // ParquetWriter::drop.
                    Err(_) => return Ok(()),
                }
            }
        });
        Self {
            tx: Some(tx),
            err_rx,
            handle: Some(handle),
        }
    }

    /// Hands `batch` to the worker; blocks only while the bounded queue is full.
    fn send_batch(&mut self, batch: RecordBatch) -> Result<(), String> {
        self.tx
            .as_ref()
            .expect("sender stays until finish/drop")
            .send(BatchMsg::Batch(batch))
            .map_err(|e| format!("send trace batch to flush worker: {e}"))
    }

    /// Sends [`BatchMsg::Close`], joins the worker, and returns its result.
    fn close(mut self) -> Result<(), String> {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(BatchMsg::Close);
        }
        match self
            .handle
            .take()
            .expect("handle stays until finish")
            .join()
        {
            Ok(result) => result,
            Err(e) => Err(format!("flush worker failed: {e:?}")),
        }
    }

    /// Drops the sender so the worker exits without closing, then joins it.
    fn shutdown(mut self) {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Generates a time-ordered RFC 9562 UUIDv7 string using UTC epoch milliseconds and `OsRng`.
pub fn generate_run_id(now: SystemTime) -> String {
    let ts_ms = now
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let mut b = [0u8; 16];
    OsRng.fill_bytes(&mut b);
    let ts_bytes = ts_ms.to_be_bytes();
    b[0..6].copy_from_slice(&ts_bytes[2..8]);
    b[6] = (b[6] & 0x0f) | 0x70;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15],
    )
}

fn wide_schema() -> Arc<Schema> {
    let mut fields = vec![
        Field::new("run_id", DataType::Utf8, false),
        Field::new("commit", DataType::Utf8, true),
        Field::new("seed", DataType::UInt64, false),
        Field::new("env", DataType::Utf8, false),
        Field::new("phase", DataType::Utf8, false),
        Field::new("elapsed_ms", DataType::UInt64, false),
        Field::new("row_kind", DataType::Utf8, false),
    ];
    SampleColumns::append_fields(&mut fields);
    fields.push(Field::new("event_kind", DataType::Utf8, true));
    fields.push(Field::new("event_target", DataType::Utf8, true));
    fields.push(Field::new("event_detail", DataType::Utf8, true));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::path::Path;

    use arrow_array::{Array, BooleanArray, RecordBatch, StringArray, UInt32Array, UInt64Array};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::sample::ProbeSample;
    use super::{ParquetWriter, TraceSample};

    fn col<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> &'a T {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .as_any()
            .downcast_ref::<T>()
            .unwrap_or_else(|| panic!("unexpected type for column {name}"))
    }

    #[test]
    fn parquet_writer_streams_event_and_sample_rows_cleanly() {
        let dir =
            std::env::temp_dir().join(format!("tiwi_dst_parquet_unit_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let tmp = dir.join("trace.parquet");

        let mut writer = ParquetWriter::create(&tmp)
            .expect("create parquet writer")
            .with_run_id("unit-run-1");
        writer.begin_run("internet");
        assert_eq!(writer.run_id(), "unit-run-1");
        writer
            .push_event(42, "warmup", 0, "run_start", None, "test")
            .expect("push event");
        let base_sample = TraceSample {
            seed: 42,
            elapsed_ms: 100,
            in_bytes_total: 1024,
            in_pkts_total: 2,
            in_frames_total: 1,
            in_keyframes_total: 1,
            source_bitrate_kbps: 8000,
            out_bytes_total: 2048,
            out_pkts_total: 4,
            viewers_total: 1,
            viewers_connected: 1,
            viewers_video_active: 1,
            cleanup_ok: true,
            rtt_p50_us: Some(15_000),
            rtt_max_us: Some(15_000),
            rtt_delta_max_us: Some(0),
            loss_max_bps: Some(0),
            all_frames_decodable_total: 1,
            all_frames_decodable_contiguous_total: 1,
            all_frames_expected_total: 1,
            all_frames_expected_active_total: 1,
            all_e2e_p50_ms: Some(10),
            all_e2e_p95_ms: Some(10),
            all_e2e_max_ms: Some(10),
            ..TraceSample::default()
        };
        writer
            .append_sample("warmup", &base_sample, None)
            .expect("push sample without recovery probe");
        writer
            .append_sample(
                "recovery",
                &TraceSample {
                    elapsed_ms: 200,
                    ..base_sample
                },
                Some(&ProbeSample {
                    connected: true,
                    video_active: true,
                    rtt_us: Some(15_000),
                    min_rtt_us: Some(15_000),
                    loss_bps: Some(0),
                    frames_decodable: 1,
                    frames_decodable_contiguous: 1,
                    frames_expected: 1,
                    frames_expected_active: 1,
                    e2e_p95_ms: Some(10),
                    e2e_last_ms: Some(9),
                    jitter_buf_len: 2,
                    ..ProbeSample::default()
                }),
            )
            .expect("push sample with recovery probe");

        let summary = writer.finish().expect("finish writer");
        assert_ne!(summary.path, tmp);
        assert_utc_timestamp_name(&summary.path);
        assert_eq!(summary.rows, 3);
        assert!(summary.file_bytes > 0);
        assert_eq!(fs::read_dir(&dir).expect("read dir").count(), 1);

        assert_written_trace_fields(&summary.path);
        let _ = fs::remove_dir_all(&dir);
    }

    fn assert_written_trace_fields(path: &Path) {
        let file = File::open(path).expect("open written parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("read parquet")
            .build()
            .expect("build reader");
        let mut read_rows = 0usize;
        let mut saw_run_id = false;
        let mut saw_e2e_last = false;
        let mut saw_jitter_buf = false;
        for batch in reader {
            let batch = batch.expect("batch");
            read_rows += batch.num_rows();
            assert!(batch.column_by_name("healthy_connected").is_none());
            let run_ids: &StringArray = col(&batch, "run_id");
            for i in 0..run_ids.len() {
                assert_eq!(run_ids.value(i), "unit-run-1");
                saw_run_id = true;
            }
            let rec_conn: &BooleanArray = col(&batch, "recovery_connected");
            assert!(rec_conn.is_null(1));
            assert!(!rec_conn.is_null(2) && rec_conn.value(2));

            let e2e_last: &UInt64Array = col(&batch, "recovery_e2e_last_ms");
            assert!(e2e_last.is_null(1));
            if !e2e_last.is_null(2) && e2e_last.value(2) == 9 {
                saw_e2e_last = true;
            }
            let jbuf: &UInt32Array = col(&batch, "recovery_jitter_buf_len");
            assert!(jbuf.is_null(1));
            if !jbuf.is_null(2) && jbuf.value(2) == 2 {
                saw_jitter_buf = true;
            }
        }
        assert_eq!(read_rows, 3);
        assert!(saw_run_id);
        assert!(saw_e2e_last);
        assert!(saw_jitter_buf);
    }

    #[test]
    fn runs_each_own_a_distinct_timestamp_file() {
        let dir = std::env::temp_dir().join(format!("tiwi_dst_parquet_own_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("trace.parquet");

        // Writer 1: two runs in one writer with distinct env, in its own timestamp file.
        let mut w1 = ParquetWriter::create(&path).expect("create writer 1");
        assert_ne!(w1.path(), path);
        assert_utc_timestamp_name(w1.path());
        w1.begin_run("internet");
        w1.push_event(10, "run", 0, "run_start", None, "first")
            .expect("run 1 event");

        w1.begin_run("lan_eth");
        w1.push_event(11, "run", 0, "run_start", None, "second")
            .expect("run 2 event");
        let s1 = w1.finish().expect("finish writer 1");
        assert_eq!(s1.rows, 2);

        // Writer 2: empty run, still its own distinct timestamp file.
        let w2 = ParquetWriter::create(&path).expect("create writer 2");
        assert_ne!(w2.path(), path);
        assert_ne!(w2.path(), s1.path);
        assert_utc_timestamp_name(w2.path());
        let w2_path = w2.path().to_path_buf();
        let s2 = w2.finish().expect("finish empty writer 2");
        assert_eq!(s2.path, w2_path);
        assert_eq!(s2.rows, 0);

        // Writer 3: another distinct file; only its own rows land in it.
        let mut w3 = ParquetWriter::create(&path).expect("create writer 3");
        assert_ne!(w3.path(), path);
        assert_ne!(w3.path(), w2_path);
        assert_utc_timestamp_name(w3.path());
        w3.begin_run("lan_wifi5g");
        w3.push_event(12, "run", 0, "run_start", None, "third")
            .expect("run 3 event");
        let s3 = w3.finish().expect("finish writer 3");
        assert_eq!(s3.rows, 1);
        assert_eq!(fs::read_dir(&dir).expect("read dir").count(), 3);

        // The bare `path` is never created; each writer's rows live in its own file.
        assert!(!path.try_exists().expect("stat path"));
        assert_eq!(read_envs(&s1.path), vec!["internet", "lan_eth"]);
        assert_eq!(read_envs(&s3.path), vec!["lan_wifi5g"]);

        let _ = fs::remove_dir_all(&dir);
    }

    fn assert_utc_timestamp_name(path: &Path) {
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .expect("file name");
        let mut parts = name.split('.');
        assert_eq!(parts.next(), Some("trace"));
        let stamp = parts.next().expect("timestamp segment");
        assert!(
            stamp.starts_with('2') && stamp.len() >= 15 && stamp.contains('Z'),
            "{name}"
        );
        assert_eq!(parts.next(), Some("parquet"));
        assert!(parts.next().is_none());
    }

    fn read_envs(path: &Path) -> Vec<String> {
        let file = File::open(path).expect("open written parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .expect("read")
            .build()
            .expect("build reader");
        let mut envs = Vec::new();
        for batch in reader {
            let batch = batch.expect("batch");
            let env_col: &StringArray = col(&batch, "env");
            for i in 0..env_col.len() {
                envs.push(env_col.value(i).to_owned());
            }
        }
        envs
    }
}
