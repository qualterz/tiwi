use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::builder::{BooleanBuilder, StringBuilder, UInt32Builder, UInt64Builder};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};
use rand::RngCore;
use rand::rngs::OsRng;
use tiwi_daemon::format_utc_filename_ts;

const ONLINE_BATCH_ROWS: usize = 65_536;
const INITIAL_BUILDER_CAP: usize = 8_192;
const RECOMPRESS_BATCH_ROWS: usize = 65_536;
const RECOMPRESS_ROW_GROUP_ROWS: usize = 1_048_576;
const RECOMPRESS_ZSTD_LEVEL: i32 = 9;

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
    b[6] = (b[6] & 0x0f) | 0x70; // version 7
    b[8] = (b[8] & 0x3f) | 0x80; // RFC 4122/9562 variant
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

/// Git commit baked in by `build.rs` (`git rev-parse HEAD` at compile time). `None` when the
/// build had no git repo available, so the column stays null instead of failing the run.
pub const COMMIT: Option<&str> = option_env!("DST_COMMIT");

pub struct TraceSummary {
    pub path: PathBuf,
    pub rows: u64,
    pub total_rows: u64,
    pub online_bytes: u64,
    pub final_bytes: u64,
    pub appended: bool,
}

pub(crate) struct EventRow<'a> {
    pub seed: u64,
    pub elapsed_ms: u64,
    pub kind: &'a str,
    pub target: Option<&'a str>,
    pub detail: &'a str,
}

macro_rules! col_dtype {
    (Option $t:ident) => {
        col_dtype!($t)
    };
    (u64) => {
        DataType::UInt64
    };
    (u32) => {
        DataType::UInt32
    };
    (bool) => {
        DataType::Boolean
    };
}

macro_rules! col_builder {
    (Option $t:ident) => {
        col_builder!($t)
    };
    (u64) => {
        UInt64Builder
    };
    (u32) => {
        UInt32Builder
    };
    (bool) => {
        BooleanBuilder
    };
}

macro_rules! col_append {
    ($builder:expr, $val:expr, Option) => {
        $builder.append_option($val)
    };
    ($builder:expr, $val:expr, $other:ident) => {
        $builder.append_value($val)
    };
}

/// Single source of truth for all wide-table sample columns: generates `SampleRow`,
/// `wide_schema()`, and `TraceBuffer`'s builders, `push_sample`, `push_event`, and `flush`.
macro_rules! define_sample_columns {
    ($( $name:ident : $kind:ident $( < $inner:ident > )? ),* $(,)?) => {
        pub(crate) struct SampleRow {
            pub seed: u64,
            pub elapsed_ms: u64,
            $( pub $name: $kind $( < $inner > )?, )*
        }

        fn wide_schema() -> Arc<Schema> {
            Arc::new(Schema::new(vec![
                Field::new("run_id", DataType::Utf8, false),
                Field::new("commit", DataType::Utf8, true),
                Field::new("seed", DataType::UInt64, false),
                Field::new("elapsed_ms", DataType::UInt64, false),
                Field::new("row_kind", DataType::Utf8, false),
                $( Field::new(stringify!($name), col_dtype!($kind $( $inner )?), true), )*
                Field::new("event_kind", DataType::Utf8, true),
                Field::new("event_target", DataType::Utf8, true),
                Field::new("event_detail", DataType::Utf8, true),
            ]))
        }

        /// Per-seed local column buffer that periodically flushes batches to the shared `TraceWriter`.
        pub(crate) struct TraceBuffer {
            writer: Arc<TraceWriter>,
            len: usize,
            run_id: StringBuilder,
            commit: StringBuilder,
            seed: UInt64Builder,
            elapsed_ms: UInt64Builder,
            row_kind: StringBuilder,
            $( $name: col_builder!($kind $( $inner )?), )*
            event_kind: StringBuilder,
            event_target: StringBuilder,
            event_detail: StringBuilder,
        }

        impl TraceBuffer {
            pub(crate) fn new(writer: Arc<TraceWriter>) -> Self {
                Self::with_capacity(writer, INITIAL_BUILDER_CAP)
            }

            fn with_capacity(writer: Arc<TraceWriter>, cap: usize) -> Self {
                Self {
                    writer,
                    len: 0,
                    run_id: StringBuilder::with_capacity(cap, cap * 36),
                    commit: StringBuilder::with_capacity(cap, cap * 40),
                    seed: UInt64Builder::with_capacity(cap),
                    elapsed_ms: UInt64Builder::with_capacity(cap),
                    row_kind: StringBuilder::with_capacity(cap, cap * 8),
                    $( $name: <col_builder!($kind $( $inner )?)>::with_capacity(cap), )*
                    event_kind: StringBuilder::with_capacity(cap, cap * 16),
                    event_target: StringBuilder::with_capacity(cap, cap * 16),
                    event_detail: StringBuilder::with_capacity(cap, cap * 64),
                }
            }

            pub(crate) fn push_sample(&mut self, s: &SampleRow) -> Result<(), String> {
                self.run_id.append_value(&self.writer.run_id);
                self.commit.append_option(self.writer.commit);
                self.seed.append_value(s.seed);
                self.elapsed_ms.append_value(s.elapsed_ms);
                self.row_kind.append_value("sample");
                $( col_append!(self.$name, s.$name, $kind); )*
                self.event_kind.append_null();
                self.event_target.append_null();
                self.event_detail.append_null();
                self.finish_row()
            }

            pub(crate) fn push_event(&mut self, e: &EventRow<'_>) -> Result<(), String> {
                self.run_id.append_value(&self.writer.run_id);
                self.commit.append_option(self.writer.commit);
                self.seed.append_value(e.seed);
                self.elapsed_ms.append_value(e.elapsed_ms);
                self.row_kind.append_value("event");
                $( self.$name.append_null(); )*
                self.event_kind.append_value(e.kind);
                self.event_target.append_option(e.target);
                self.event_detail.append_value(e.detail);
                self.finish_row()
            }

            fn finish_row(&mut self) -> Result<(), String> {
                self.len += 1;
                if self.len >= ONLINE_BATCH_ROWS {
                    self.flush()?;
                }
                Ok(())
            }

            pub(crate) fn flush(&mut self) -> Result<(), String> {
                if self.len == 0 {
                    return Ok(());
                }
                let cols: Vec<ArrayRef> = vec![
                    Arc::new(self.run_id.finish()),
                    Arc::new(self.commit.finish()),
                    Arc::new(self.seed.finish()),
                    Arc::new(self.elapsed_ms.finish()),
                    Arc::new(self.row_kind.finish()),
                    $( Arc::new(self.$name.finish()), )*
                    Arc::new(self.event_kind.finish()),
                    Arc::new(self.event_target.finish()),
                    Arc::new(self.event_detail.finish()),
                ];
                let batch = RecordBatch::try_new(Arc::clone(&self.writer.schema), cols)
                    .map_err(|e| format!("build trace record batch: {e}"))?;
                self.len = 0;
                self.writer.write_batch(&batch)
            }
        }

        impl Drop for TraceBuffer {
            fn drop(&mut self) {
                let _ = self.flush();
            }
        }
    };
}

define_sample_columns! {
    // Ingest cumulative counters
    in_bytes_total: u64,
    in_pkts_total: u64,
    in_frames_total: u64,
    in_keyframes_total: u64,
    // Egress cumulative counters
    out_bytes_total: u64,
    out_pkts_total: u64,
    udp_drops_total: u64,
    pacer_drops_total: u64,
    send_errors_total: u64,
    pli_total: u64,
    offers_rejected_total: u64,
    // Pacer gauges
    pacer_queued_bytes: u64,
    pacer_queue_len: u32,
    pacer_priority_len: u32,
    pacer_rate_bps: u64,
    pacer_max_queue: u32,
    pacer_congested: bool,
    // Host link ground truth
    host_uplink_cap_bps: Option<u64>,
    host_uplink_queue_us: u32,
    host_uplink_drops_total: u64,
    host_uplink_mtu_drops_total: u64,
    host_blackout: bool,
    host_wouldblock_bps: u32,
    // Viewer & relay gauges
    viewers_total: u32,
    viewers_connected: u32,
    viewers_congested: u32,
    relay_congested: bool,
    rtt_p50_us: Option<u64>,
    rtt_max_us: Option<u64>,
    rtt_delta_max_us: Option<u64>,
    loss_max_bps: Option<u32>,
    // Healthy viewer ground truth
    healthy_rtt_us: Option<u64>,
    healthy_min_rtt_us: Option<u64>,
    healthy_loss_bps: Option<u32>,
    healthy_frames_decodable_total: u64,
    healthy_frames_expected_total: u64,
    healthy_audio_rx_total: u64,
    healthy_max_freeze_ms: u64,
    healthy_e2e_last_ms: Option<u64>,
    healthy_jitter_buf_len: Option<u32>,
    // Aggregate viewer ground truth
    all_frames_decodable_total: u64,
    all_frames_expected_total: u64,
    all_audio_rx_total: u64,
    all_e2e_max_ms: Option<u64>,
}

struct InnerWriter {
    writer: ArrowWriter<File>,
    rows: u64,
}

fn copy_parquet_batches(src_path: &Path, dst: &mut ArrowWriter<File>) -> Result<u64, String> {
    let src = File::open(src_path)
        .map_err(|e| format!("open {} for recompression: {e}", src_path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(src)
        .map_err(|e| format!("read parquet header {}: {e}", src_path.display()))?
        .with_batch_size(RECOMPRESS_BATCH_ROWS)
        .build()
        .map_err(|e| format!("build parquet reader {}: {e}", src_path.display()))?;

    let mut total = 0u64;
    for batch in reader {
        let batch = batch.map_err(|e| format!("read parquet batch {}: {e}", src_path.display()))?;
        total += batch.num_rows() as u64;
        dst.write(&batch)
            .map_err(|e| format!("write recompressed batch: {e}"))?;
    }
    Ok(total)
}

/// Shared online Parquet writer for a DST run. Workers buffer rows locally in `TraceBuffer`
/// and flush compressed RowGroups into one wide-table `.parquet` file (or a staging file when
/// appending to an existing file), then `finish()` recompresses with Zstd level 9 and large
/// RowGroups.
pub struct TraceWriter {
    path: PathBuf,
    write_path: PathBuf,
    append_from: Option<PathBuf>,
    run_id: String,
    commit: Option<&'static str>,
    schema: Arc<Schema>,
    inner: Mutex<Option<InnerWriter>>,
}

impl TraceWriter {
    pub fn create(
        path: impl AsRef<Path>,
        run_id: String,
        now: SystemTime,
    ) -> Result<Arc<Self>, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .map_err(|e| format!("create trace dir {}: {e}", parent.display()))?;
        }

        let schema = wide_schema();
        let existing_nonempty = fs::metadata(&path).map(|m| m.len() > 0).unwrap_or(false);
        let (write_path, append_from) = if existing_nonempty {
            let existing = File::open(&path)
                .map_err(|e| format!("open existing trace {}: {e}", path.display()))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(existing)
                .map_err(|e| format!("read existing trace {}: {e}", path.display()))?;
            if builder.schema().as_ref() != schema.as_ref() {
                return Err(format!(
                    "existing trace {} has an incompatible schema; specify a new trace path",
                    path.display()
                ));
            }
            drop(builder);

            let ts = format_utc_filename_ts(now);
            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or_else(|| format!("trace path {} has no file name", path.display()))?;
            let staging = path
                .parent()
                .unwrap_or_else(|| Path::new(""))
                .join(format!("{stem}.append-{ts}.parquet"));
            (staging, Some(path.clone()))
        } else {
            (path.clone(), None)
        };

        let file = File::create(&write_path)
            .map_err(|e| format!("create trace file {}: {e}", write_path.display()))?;
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
            .set_max_row_group_size(ONLINE_BATCH_ROWS)
            .build();
        let writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
            .map_err(|e| format!("init parquet writer: {e}"))?;
        Ok(Arc::new(Self {
            path,
            write_path,
            append_from,
            run_id,
            commit: COMMIT,
            schema,
            inner: Mutex::new(Some(InnerWriter { writer, rows: 0 })),
        }))
    }

    pub fn is_appending(&self) -> bool {
        self.append_from.is_some()
    }

    pub fn write_event(
        self: &Arc<Self>,
        seed: u64,
        elapsed_ms: u64,
        kind: &str,
        target: Option<&str>,
        detail: &str,
    ) -> Result<(), String> {
        let mut buf = TraceBuffer::with_capacity(Arc::clone(self), 1);
        buf.push_event(&EventRow {
            seed,
            elapsed_ms,
            kind,
            target,
            detail,
        })?;
        buf.flush()
    }

    pub(crate) fn write_batch(&self, batch: &RecordBatch) -> Result<(), String> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut guard = self.inner.lock().unwrap();
        let Some(inner) = guard.as_mut() else {
            return Err("trace writer already closed".to_string());
        };
        inner
            .writer
            .write(batch)
            .map_err(|e| format!("write parquet batch: {e}"))?;
        inner
            .writer
            .flush()
            .map_err(|e| format!("flush parquet row group: {e}"))?;
        inner.rows += batch.num_rows() as u64;
        Ok(())
    }

    /// Closes the online Parquet writer and recompresses the file (merging any existing
    /// file when appending) with Zstd level 9 and large RowGroups.
    pub fn finish(&self) -> Result<TraceSummary, String> {
        let rows = {
            let mut guard = self.inner.lock().unwrap();
            let Some(inner) = guard.take() else {
                return Err("trace writer already finished".to_string());
            };
            inner
                .writer
                .close()
                .map_err(|e| format!("close online parquet writer: {e}"))?;
            inner.rows
        };

        let appended = self.append_from.is_some();
        let online_bytes = fs::metadata(&self.write_path).map(|m| m.len()).unwrap_or(0);
        if rows == 0 {
            if appended {
                let _ = fs::remove_file(&self.write_path);
            }
            let final_bytes = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
            return Ok(TraceSummary {
                path: self.path.clone(),
                rows: 0,
                total_rows: 0,
                online_bytes,
                final_bytes,
                appended,
            });
        }

        let mut tmp_os = self.path.as_os_str().to_os_string();
        tmp_os.push(".recompress.tmp");
        let tmp_path = PathBuf::from(tmp_os);

        let recompress_res = (|| -> Result<u64, String> {
            let dst = File::create(&tmp_path)
                .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;
            let props = WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(Compression::ZSTD(
                    ZstdLevel::try_new(RECOMPRESS_ZSTD_LEVEL).unwrap(),
                ))
                .set_dictionary_enabled(true)
                .set_max_row_group_size(RECOMPRESS_ROW_GROUP_ROWS)
                .build();
            let mut writer = ArrowWriter::try_new(dst, Arc::clone(&self.schema), Some(props))
                .map_err(|e| format!("init recompress writer: {e}"))?;

            let mut total_rows = 0u64;
            if let Some(existing) = &self.append_from {
                total_rows += copy_parquet_batches(existing, &mut writer)?;
            }
            total_rows += copy_parquet_batches(&self.write_path, &mut writer)?;
            writer
                .close()
                .map_err(|e| format!("close recompressed parquet: {e}"))?;
            Ok(total_rows)
        })();

        let total_rows = match recompress_res {
            Ok(n) => n,
            Err(err) => {
                let _ = fs::remove_file(&tmp_path);
                return Err(err);
            }
        };

        fs::rename(&tmp_path, &self.path).map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            format!(
                "replace {} with recompressed trace: {e}",
                self.path.display()
            )
        })?;
        if appended {
            let _ = fs::remove_file(&self.write_path);
        }
        let final_bytes = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);

        Ok(TraceSummary {
            path: self.path.clone(),
            rows,
            total_rows,
            online_bytes,
            final_bytes,
            appended,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::Array;

    use super::*;

    fn sample_row(seed: u64, i: u64) -> SampleRow {
        SampleRow {
            seed,
            elapsed_ms: i * 100,
            in_bytes_total: i * 100_000,
            in_pkts_total: i * 80,
            in_frames_total: i * 6,
            in_keyframes_total: 1,
            out_bytes_total: i * 300_000,
            out_pkts_total: i * 240,
            udp_drops_total: 0,
            pacer_drops_total: 0,
            send_errors_total: 0,
            pli_total: 0,
            offers_rejected_total: 0,
            pacer_queued_bytes: 1_200,
            pacer_queue_len: 1,
            pacer_priority_len: 0,
            pacer_rate_bps: 30_000_000,
            pacer_max_queue: 256,
            pacer_congested: false,
            host_uplink_cap_bps: Some(50_000_000),
            host_uplink_queue_us: 1_500,
            host_uplink_drops_total: 0,
            host_uplink_mtu_drops_total: 0,
            host_blackout: false,
            host_wouldblock_bps: 0,
            viewers_total: 3,
            viewers_connected: 3,
            viewers_congested: 0,
            relay_congested: false,
            rtt_p50_us: Some(22_000),
            rtt_max_us: Some(35_000),
            rtt_delta_max_us: Some(2_000),
            loss_max_bps: Some(0),
            healthy_rtt_us: Some(20_000),
            healthy_min_rtt_us: Some(18_000),
            healthy_loss_bps: Some(0),
            healthy_frames_decodable_total: i * 6,
            healthy_frames_expected_total: i * 6,
            healthy_audio_rx_total: i * 5,
            healthy_max_freeze_ms: 0,
            healthy_e2e_last_ms: Some(18),
            healthy_jitter_buf_len: Some(1),
            all_frames_decodable_total: i * 18,
            all_frames_expected_total: i * 18,
            all_audio_rx_total: i * 15,
            all_e2e_max_ms: Some(32),
        }
    }

    #[test]
    fn online_write_append_and_recompress_roundtrip() {
        let dir = std::env::temp_dir().join(format!("tiwi-dst-trace-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("trace.parquet");

        // Run 1: create new file
        let t1 = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let id1 = generate_run_id(t1);
        let writer = TraceWriter::create(&path, id1.clone(), t1).expect("create trace");
        assert!(!writer.is_appending());
        {
            let mut buf = TraceBuffer::new(Arc::clone(&writer));
            buf.push_event(&EventRow {
                seed: 42,
                elapsed_ms: 0,
                kind: "run_start",
                target: None,
                detail: "bitrate=8000kbps fps=60",
            })
            .unwrap();
            for i in 0..10u64 {
                buf.push_sample(&sample_row(42, i)).unwrap();
            }
            buf.flush().unwrap();
        }
        writer
            .write_event(42, 1_000, "run_end", Some("ok"), "")
            .unwrap();
        let s1 = writer.finish().expect("finish run 1");
        assert!(!s1.appended);
        assert_eq!(s1.rows, 12);
        assert_eq!(s1.total_rows, 12);
        assert!(s1.final_bytes > 0);

        // Run 2: append to existing file
        let t2 = UNIX_EPOCH + Duration::from_secs(1_700_000_060);
        let id2 = generate_run_id(t2);
        assert!(id1 < id2);
        let writer2 = TraceWriter::create(&path, id2, t2).expect("append trace");
        assert!(writer2.is_appending());
        {
            let mut buf = TraceBuffer::new(Arc::clone(&writer2));
            for i in 0..5u64 {
                buf.push_sample(&sample_row(43, i)).unwrap();
            }
            buf.flush().unwrap();
        }
        writer2
            .write_event(43, 500, "run_end", Some("abort"), "healthy viewer dropped")
            .unwrap();
        let s2 = writer2.finish().expect("finish run 2");
        assert!(s2.appended);
        assert_eq!(s2.rows, 6);
        assert_eq!(s2.total_rows, 18);

        // Verify merged row count and that no staging/temp files remain
        let file = File::open(&path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let mut total_rows: usize = 0;
        for batch in reader {
            let batch = batch.unwrap();
            total_rows += batch.num_rows();
            let col = batch
                .column_by_name("commit")
                .expect("commit column present")
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .expect("commit column is Utf8");
            for i in 0..col.len() {
                assert_eq!(col.value(i), COMMIT.unwrap_or(""));
            }
        }
        assert_eq!(total_rows, 18);
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
