use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

/// Rows per flush handoff; matches the row-group size so each batch becomes one row group.
pub(super) const ONLINE_BATCH_ROWS: usize = 16_384;
const PARQUET_ROW_GROUP_ROWS: usize = 16_384;
const PARQUET_ZSTD_LEVEL: i32 = 3;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) fn writer_properties() -> Result<WriterProperties, String> {
    let zstd =
        ZstdLevel::try_new(PARQUET_ZSTD_LEVEL).map_err(|e| format!("invalid zstd level: {e}"))?;
    Ok(WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(zstd))
        .set_max_row_group_size(PARQUET_ROW_GROUP_ROWS)
        .build())
}

pub(super) fn temp_sibling_path(path: &Path, tag: &str) -> PathBuf {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("trace.parquet");
    sibling_in_dir(path, &format!("{name}.{tag}-{pid}-{seq}.tmp"))
}

/// Builds `<stem>.<YYYYMMDD-HHMMSS>Z.<ext>` beside `path` so every run owns a
/// readable, chronologically sortable file. When that name is taken (two runs
/// in the same second), a `-2`, `-3`, ... counter is appended before the
/// extension until the name is free.
pub(super) fn timestamp_sibling_path(path: &Path, now: SystemTime) -> PathBuf {
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("trace");
    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("parquet");
    let secs = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let (year, month, day) = civil_from_days(i64::try_from(secs / 86_400).unwrap_or(i64::MAX));
    let time = secs % 86_400;
    let stamp = format!(
        "{year:04}{month:02}{day:02}-{:02}{:02}{:02}Z",
        time / 3_600,
        (time / 60) % 60,
        time % 60
    );
    let mut counter = 1;
    loop {
        let name = if counter == 1 {
            format!("{stem}.{stamp}.{ext}")
        } else {
            format!("{stem}.{stamp}-{counter}.{ext}")
        };
        let candidate = sibling_in_dir(path, &name);
        if !candidate.try_exists().unwrap_or(true) {
            return candidate;
        }
        counter += 1;
    }
}

/// Joins `name` into `path`'s parent directory, or the working directory when
/// the path has no parent.
fn sibling_in_dir(path: &Path, name: &str) -> PathBuf {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(name),
        _ => PathBuf::from(name),
    }
}

/// Converts days since the Unix epoch to a civil `(year, month, day)` date
/// (Howard Hinnant's `civil_from_days` algorithm, valid for all `i64` days).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::SystemTime;

    use super::{civil_from_days, timestamp_sibling_path};

    #[test]
    fn civil_dates_match_known_days_since_epoch() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_805), (2026, 12, 18));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
    }

    #[test]
    fn every_run_gets_a_timestamp_name_even_when_the_plain_path_is_free() {
        let dir = std::env::temp_dir().join(format!("tiwi_dst_trace_sib_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create dir");
        let path = dir.join("trace.parquet");
        let now = SystemTime::now();

        let first = timestamp_sibling_path(&path, now);
        let first_name = first
            .file_name()
            .and_then(|s| s.to_str())
            .expect("file name");
        assert!(first_name.starts_with("trace."), "{first_name}");
        assert!(first_name.ends_with("Z.parquet"), "{first_name}");
        assert_ne!(first, path);

        fs::write(&first, []).expect("occupy first name");
        let second = timestamp_sibling_path(&path, now);

        assert_ne!(first, second);
        let name = second
            .file_name()
            .and_then(|s| s.to_str())
            .expect("file name");
        assert!(name.ends_with("Z-2.parquet"), "{name}");

        let _ = fs::remove_dir_all(&dir);
    }
}
