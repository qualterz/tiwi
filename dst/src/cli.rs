use std::path::PathBuf;

use clap::Parser;

use tiwi_dst::{COMMIT, LogLevel};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SeedArg {
    Fixed(u64),
    Random,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CountArg {
    Finite(usize),
    Infinite,
}

impl CountArg {
    pub(crate) fn label(self) -> String {
        match self {
            Self::Finite(n) => n.to_string(),
            Self::Infinite => "infinite".to_string(),
        }
    }

    pub(crate) fn allows(self, idx: u64) -> bool {
        match self {
            Self::Finite(n) => idx < n as u64,
            Self::Infinite => true,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "tiwi-dst",
    version = COMMIT.unwrap_or("unknown"),
    about = "Deterministic simulation swarm test runner for tiwi-daemon"
)]
pub(crate) struct CliArgs {
    /// Simulated duration per run (seconds by default, or use s/m/h/d suffixes like 600s, 1h30m, 1d)
    #[arg(
        short = 'd',
        long = "duration",
        value_name = "DURATION",
        value_parser = parse_duration_secs,
        help_heading = "Simulation"
    )]
    pub(crate) duration_secs: u64,

    /// Wall-clock timeout per seed (seconds by default, or use s/m/h/d suffixes like 30s, 2m)
    #[arg(
        short = 't',
        long = "timeout",
        value_name = "DURATION",
        value_parser = parse_duration_secs,
        help_heading = "Simulation"
    )]
    pub(crate) timeout_secs: Option<u64>,

    /// Number of simulation runs (>= 1 or "infinite")
    #[arg(
        short = 'c',
        long = "count",
        value_name = "COUNT",
        default_value = "1",
        value_parser = parse_count,
        help_heading = "Simulation"
    )]
    pub(crate) count: CountArg,

    /// Starting RNG seed (u64 or "random")
    #[arg(
        long,
        value_name = "SEED",
        default_value = "random",
        value_parser = parse_seed,
        help_heading = "Simulation"
    )]
    pub(crate) seed: SeedArg,

    /// Parquet trace output path (a UTC-timestamp-suffixed sibling file is used when the path exists)
    #[arg(
        long = "trace",
        value_name = "PATH",
        value_parser = parse_nonempty_path,
        help_heading = "Output"
    )]
    pub(crate) trace_file: Option<PathBuf>,

    /// Parquet sampling interval in milliseconds
    #[arg(
        long = "sample-interval",
        value_name = "MS",
        default_value_t = 100,
        value_parser = parse_positive_u64,
        help_heading = "Output"
    )]
    pub(crate) sample_interval_ms: u64,

    /// Virtual-clock tracing log level
    #[arg(
        long = "log-level",
        value_name = "LEVEL",
        value_enum,
        default_value_t = LogLevel::Off,
        ignore_case = true,
        help_heading = "Output"
    )]
    pub(crate) log_level: LogLevel,
}

fn parse_seed(raw: &str) -> Result<SeedArg, String> {
    if raw.eq_ignore_ascii_case("random") {
        Ok(SeedArg::Random)
    } else {
        raw.parse::<u64>()
            .map(SeedArg::Fixed)
            .map_err(|_| "expected u64 or 'random'".to_string())
    }
}

fn parse_count(raw: &str) -> Result<CountArg, String> {
    if raw.eq_ignore_ascii_case("infinite") {
        return Ok(CountArg::Infinite);
    }
    let count: usize = raw
        .parse()
        .map_err(|_| "expected integer >= 1 or 'infinite'".to_string())?;
    if count == 0 {
        return Err("expected integer >= 1 or 'infinite'".into());
    }
    Ok(CountArg::Finite(count))
}

fn parse_duration_secs(raw: &str) -> Result<u64, String> {
    if raw.is_empty() {
        return Err("expected a duration like 600, 90s, 1h30m, or 1d".into());
    }
    let invalid = || "invalid duration; use bare seconds or s/m/h/d groups like 1h30m".to_string();

    let chars: Vec<char> = raw.chars().collect();
    let mut total: u64 = 0;
    let mut i = 0;
    loop {
        let num_start = i;
        while i < chars.len() && chars[i].is_ascii_digit() {
            i += 1;
        }
        if num_start == i {
            return Err(invalid()); // missing leading number, or gap like "600 s"
        }
        let num: u64 = chars[num_start..i]
            .iter()
            .collect::<String>()
            .parse()
            .map_err(|_| invalid())?;

        let unit_start = i;
        while i < chars.len() && !chars[i].is_ascii_digit() {
            i += 1;
        }
        let unit: String = chars[unit_start..i].iter().collect();
        let factor = match unit.to_ascii_lowercase().as_str() {
            "" if num_start == 0 => 1, // bare number is only valid as the whole value
            "s" => 1,
            "m" => 60,
            "h" => 3_600,
            "d" => 86_400,
            _ => return Err(invalid()),
        };
        total = total
            .checked_add(num.checked_mul(factor).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;

        if i == chars.len() {
            break;
        }
    }
    if total == 0 {
        return Err("expected a positive duration".into());
    }
    Ok(total)
}

fn parse_positive_u64(raw: &str) -> Result<u64, String> {
    let val: u64 = raw
        .parse()
        .map_err(|_| "expected integer >= 1".to_string())?;
    if val == 0 {
        return Err("expected integer >= 1".into());
    }
    Ok(val)
}

fn parse_nonempty_path(raw: &str) -> Result<PathBuf, String> {
    if raw.trim().is_empty() {
        return Err("path cannot be empty".into());
    }
    Ok(PathBuf::from(raw))
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use clap::error::ErrorKind;
    use tiwi_dst::LogLevel;

    use super::{CliArgs, CountArg, SeedArg, parse_seed};

    fn parse(args: &[&str]) -> Result<CliArgs, clap::Error> {
        CliArgs::try_parse_from(std::iter::once("tiwi-dst").chain(args.iter().copied()))
    }

    #[test]
    fn parse_seed_accepts_integers_and_random() {
        assert_eq!(parse_seed("42"), Ok(SeedArg::Fixed(42)));
        assert_eq!(parse_seed("0"), Ok(SeedArg::Fixed(0)));
        assert_eq!(parse_seed("random"), Ok(SeedArg::Random));
        assert_eq!(parse_seed("RANDOM"), Ok(SeedArg::Random));
        assert!(parse_seed("abc").is_err());
    }

    #[test]
    fn duration_is_required_except_for_help() {
        let missing = parse(&["--seed", "42"]);
        assert_eq!(
            missing.expect_err("missing duration").kind(),
            ErrorKind::MissingRequiredArgument
        );

        let help = parse(&["--help"]).expect_err("help exits cleanly");
        assert_eq!(help.kind(), ErrorKind::DisplayHelp);
    }

    #[test]
    fn timeout_is_optional_and_accepts_duration_syntax() {
        let default = parse(&["-d", "30"]).expect("timeout omitted");
        assert_eq!(default.timeout_secs, None);

        let long = parse(&["-d", "30", "--timeout", "1m30s"]).expect("long timeout flag");
        assert_eq!(long.timeout_secs, Some(90));

        let short = parse(&["-d", "30", "-t", "15"]).expect("short timeout flag");
        assert_eq!(short.timeout_secs, Some(15));

        assert!(parse(&["-d", "30", "-t", "0"]).is_err());
        assert!(parse(&["-d", "30", "--timeout", "abc"]).is_err());
    }

    #[test]
    fn count_and_duration_validate_and_default_cleanly() {
        let cfg = parse(&["--duration", "30"]).expect("valid args");
        assert_eq!(cfg.duration_secs, 30);
        assert_eq!(cfg.count, CountArg::Finite(1));
        assert_eq!(cfg.log_level, LogLevel::Off);

        let multi =
            parse(&["--duration", "30", "--count", "5", "--seed", "42"]).expect("valid multi args");
        assert_eq!(multi.duration_secs, 30);
        assert_eq!(multi.count, CountArg::Finite(5));
        assert_eq!(multi.seed, SeedArg::Fixed(42));

        let short = parse(&["-d", "45", "-c", "4"]).expect("valid short flags");
        assert_eq!(short.duration_secs, 45);
        assert_eq!(short.count, CountArg::Finite(4));

        let inf = parse(&["-d", "30", "-c", "infinite"]).expect("valid infinite short flag");
        assert_eq!(inf.count, CountArg::Infinite);

        let inf_upper =
            parse(&["--duration", "30", "--count", "INFINITE"]).expect("valid INFINITE flag");
        assert_eq!(inf_upper.count, CountArg::Infinite);

        let log_upper =
            parse(&["-d", "30", "--log-level", "INFO"]).expect("case-insensitive log level");
        assert_eq!(log_upper.log_level, LogLevel::Info);

        let log_warning =
            parse(&["-d", "30", "--log-level", "warning"]).expect("warning alias for warn");
        assert_eq!(log_warning.log_level, LogLevel::Warn);

        assert!(parse(&["--duration", "0"]).is_err());
        assert!(parse(&["-d", "0"]).is_err());
        assert!(parse(&["--duration", "30", "--count", "0"]).is_err());
        assert!(parse(&["-d", "30", "-c", "0"]).is_err());
        assert!(parse(&["-d", "30", "-c", "inf"]).is_err());
        assert!(parse(&["--duration", "30", "--count", "abc"]).is_err());
        assert!(parse(&["-d", "30", "--sample-interval", "0"]).is_err());
        assert!(parse(&["-d", "30", "--trace", ""]).is_err());
        assert!(parse(&["-d", "30", "--log-level", "verbose"]).is_err());
    }

    #[test]
    fn duration_accepts_unit_suffixes() {
        let secs = parse(&["-d", "600s"]).expect("seconds suffix");
        assert_eq!(secs.duration_secs, 600);

        let upper_secs = parse(&["-d", "600S"]).expect("uppercase seconds suffix");
        assert_eq!(upper_secs.duration_secs, 600);

        let mins = parse(&["-d", "600m"]).expect("minutes suffix");
        assert_eq!(mins.duration_secs, 600 * 60);

        let hours = parse(&["-d", "600H"]).expect("uppercase hours suffix");
        assert_eq!(hours.duration_secs, 600 * 3_600);

        let days = parse(&["-d", "1d"]).expect("days suffix");
        assert_eq!(days.duration_secs, 86_400);
    }

    #[test]
    fn duration_accepts_compound_units() {
        let compound = parse(&["-d", "1h30m"]).expect("compound hours+minutes");
        assert_eq!(compound.duration_secs, 3_600 + 30 * 60);

        let triple = parse(&["-d", "1d12h30m"]).expect("compound days+hours+minutes");
        assert_eq!(triple.duration_secs, 86_400 + 12 * 3_600 + 30 * 60);

        let zero_groups =
            parse(&["-d", "0h0m2s"]).expect("zero groups allowed when total is positive");
        assert_eq!(zero_groups.duration_secs, 2);
    }

    #[test]
    fn duration_rejects_malformed_values() {
        assert!(parse(&["-d", ""]).is_err());
        assert!(parse(&["-d", "600 s"]).is_err());
        assert!(parse(&["-d", "1h00"]).is_err());
        assert!(parse(&["-d", "0s"]).is_err());
        assert!(parse(&["-d", "1h30x"]).is_err());
    }
}
