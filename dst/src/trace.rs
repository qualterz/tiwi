use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow_array::builder::{
    BooleanBuilder, Float64Builder, StringBuilder, UInt32Builder, UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

const ONLINE_BATCH_ROWS: usize = 8_192;
const RECOMPRESS_BATCH_ROWS: usize = 65_536;
const RECOMPRESS_ROW_GROUP_ROWS: usize = 1_048_576;

pub struct TraceSummary {
    pub path: PathBuf,
    pub rows: u64,
    pub online_bytes: u64,
    pub final_bytes: u64,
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
    (f64) => {
        DataType::Float64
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
    (f64) => {
        Float64Builder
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
                Self {
                    writer,
                    len: 0,
                    seed: UInt64Builder::with_capacity(ONLINE_BATCH_ROWS),
                    elapsed_ms: UInt64Builder::with_capacity(ONLINE_BATCH_ROWS),
                    row_kind: StringBuilder::with_capacity(ONLINE_BATCH_ROWS, ONLINE_BATCH_ROWS * 8),
                    $( $name: <col_builder!($kind $( $inner )?)>::with_capacity(ONLINE_BATCH_ROWS), )*
                    event_kind: StringBuilder::with_capacity(ONLINE_BATCH_ROWS, 1024),
                    event_target: StringBuilder::with_capacity(ONLINE_BATCH_ROWS, 1024),
                    event_detail: StringBuilder::with_capacity(ONLINE_BATCH_ROWS, 4096),
                }
            }

            pub(crate) fn push_sample(&mut self, s: &SampleRow) -> Result<(), String> {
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
    pacer_rate_bps: f64,
    pacer_max_queue: u32,
    pacer_congested: bool,
    // Host link ground truth
    host_uplink_cap_bps: Option<f64>,
    host_uplink_queue_ms: f64,
    host_uplink_drops_total: u64,
    host_uplink_mtu_drops_total: u64,
    host_blackout: bool,
    host_wouldblock_prob: f64,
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

/// Shared online Parquet writer for a DST run. Workers buffer rows locally in `TraceBuffer`
/// and flush compressed RowGroups into one wide-table `.parquet` file, then `finish()`
/// recompresses the finished file with high-level Zstd and large RowGroups.
pub struct TraceWriter {
    path: PathBuf,
    schema: Arc<Schema>,
    inner: Mutex<Option<InnerWriter>>,
}

impl TraceWriter {
    pub fn create(path: impl AsRef<Path>) -> Result<Arc<Self>, String> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)
                .map_err(|e| format!("create trace dir {}: {e}", parent.display()))?;
        }
        let file = File::create(&path)
            .map_err(|e| format!("create trace file {}: {e}", path.display()))?;
        let schema = wide_schema();
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(1).unwrap()))
            .set_max_row_group_size(ONLINE_BATCH_ROWS)
            .build();
        let writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))
            .map_err(|e| format!("init parquet writer: {e}"))?;
        Ok(Arc::new(Self {
            path,
            schema,
            inner: Mutex::new(Some(InnerWriter { writer, rows: 0 })),
        }))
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

    /// Closes the online Parquet writer and recompresses the file with Zstd level 19
    /// and large RowGroups for maximum space efficiency.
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

        let online_bytes = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if rows == 0 {
            return Ok(TraceSummary {
                path: self.path.clone(),
                rows,
                online_bytes,
                final_bytes: online_bytes,
            });
        }

        let mut tmp_os = self.path.as_os_str().to_os_string();
        tmp_os.push(".recompress.tmp");
        let tmp_path = PathBuf::from(tmp_os);

        let recompress_res = (|| -> Result<(), String> {
            let src = File::open(&self.path)
                .map_err(|e| format!("open {} for recompression: {e}", self.path.display()))?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(src)
                .map_err(|e| format!("read parquet header: {e}"))?
                .with_batch_size(RECOMPRESS_BATCH_ROWS)
                .build()
                .map_err(|e| format!("build parquet reader: {e}"))?;

            let dst = File::create(&tmp_path)
                .map_err(|e| format!("create {}: {e}", tmp_path.display()))?;
            let props = WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(19).unwrap()))
                .set_dictionary_enabled(true)
                .set_max_row_group_size(RECOMPRESS_ROW_GROUP_ROWS)
                .build();
            let mut writer = ArrowWriter::try_new(dst, Arc::clone(&self.schema), Some(props))
                .map_err(|e| format!("init recompress writer: {e}"))?;

            for batch in reader {
                let batch = batch.map_err(|e| format!("read parquet batch: {e}"))?;
                writer
                    .write(&batch)
                    .map_err(|e| format!("write recompressed batch: {e}"))?;
            }
            writer
                .close()
                .map_err(|e| format!("close recompressed parquet: {e}"))?;
            Ok(())
        })();

        if let Err(err) = recompress_res {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }

        fs::rename(&tmp_path, &self.path).map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            format!(
                "replace {} with recompressed trace: {e}",
                self.path.display()
            )
        })?;
        let final_bytes = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);

        Ok(TraceSummary {
            path: self.path.clone(),
            rows,
            online_bytes,
            final_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn online_write_and_recompress_roundtrip() {
        let dir = std::env::temp_dir().join(format!("tiwi-dst-trace-test-{}", std::process::id()));
        let path = dir.join("trace.parquet");
        let writer = TraceWriter::create(&path).expect("create trace writer");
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
            buf.push_sample(&SampleRow {
                seed: 42,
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
                pacer_rate_bps: 30_000_000.0,
                pacer_max_queue: 256,
                pacer_congested: false,
                host_uplink_cap_bps: Some(50_000_000.0),
                host_uplink_queue_ms: 1.5,
                host_uplink_drops_total: 0,
                host_uplink_mtu_drops_total: 0,
                host_blackout: false,
                host_wouldblock_prob: 0.0,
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
            })
            .unwrap();
        }
        buf.flush().unwrap();

        let summary = writer.finish().expect("finish and recompress");
        assert_eq!(summary.rows, 11);
        assert!(summary.final_bytes > 0);

        let file = File::open(&path).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        let total_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 11);

        let _ = fs::remove_dir_all(&dir);
    }
}
