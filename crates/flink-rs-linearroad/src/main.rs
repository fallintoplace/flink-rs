// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;
use std::path::PathBuf;

use flink_rs_linearroad::{LinearRoadRunConfig, run_file};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    if config.input_path.as_os_str().is_empty() {
        return Err("missing required --input path".into());
    }
    let report = run_file(&config)?;
    println!(
        "input={},toll_alerts={},accident_alerts={},account_balances={},daily_expenditures={},travel_time_estimates={},elapsed_ms={}",
        report.input_records,
        report.toll_alerts,
        report.accident_alerts,
        report.account_balances,
        report.daily_expenditures,
        report.travel_time_estimates,
        report.elapsed.as_millis(),
    );
    println!("output_dir={}", report.output_dir.display());
    Ok(())
}

fn parse_args(
    arguments: impl IntoIterator<Item = String>,
) -> Result<LinearRoadRunConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = LinearRoadRunConfig::default();
    while let Some(argument) = arguments.next() {
        let (option, inline_value) = match argument.split_once('=') {
            Some((option, value)) => (option.to_owned(), Some(value.to_owned())),
            None => (argument, None),
        };
        if option == "--help" || option == "-h" {
            print_help();
            std::process::exit(0);
        }
        if option == "--runtime" {
            config.use_local_runtime = true;
            continue;
        }
        if option == "--pace" {
            config.pace_input = true;
            continue;
        }
        if option == "--legacy-validator-compat" {
            config.legacy_validator_compat = true;
            continue;
        }
        let value = match inline_value {
            Some(value) => value,
            None => arguments
                .next()
                .ok_or_else(|| format!("missing value for {option}"))?,
        };
        match option.as_str() {
            "--input" => config.input_path = PathBuf::from(value),
            "--output-dir" => config.output_dir = PathBuf::from(value),
            "--segment-history" => config.segment_history_path = Some(PathBuf::from(value)),
            "--toll-history" => config.toll_history_path = Some(PathBuf::from(value)),
            "--start-dow" => config.start_day_of_week = value.parse()?,
            "--max-records" => config.max_records = Some(value.parse()?),
            "--travel-time-encoding" => match value.as_str() {
                "zero-based" => config.zero_based_travel_time = true,
                "one-based" => config.zero_based_travel_time = false,
                _ => {
                    return Err(format!(
                        "unknown travel-time encoding {value:?}; expected zero-based or one-based"
                    )
                    .into());
                }
            },
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }
    Ok(config)
}

fn print_help() {
    println!(
        "Run the Linear Road workload with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-linearroad --release -- [OPTIONS]\n\
         \n\
         Options:\n\
         --input <path>             Official 15-column input CSV (required)\n\
         --output-dir <path>        Directory for five output CSV files\n\
         --segment-history <path>   Optional SegmentHistory CSV\n\
         --toll-history <path>      Optional TollHistory CSV\n\
         --start-dow <0..6>         Weekday at simulation time zero (default: 0)\n\
         --travel-time-encoding <zero-based|one-based>  Default: zero-based\n\
         --max-records <count>      Stop after this many rows for smoke runs\n\
         --legacy-validator-compat  Match legacy 120-second stop grouping\n\
         --pace                     Deliver rows on their simulation timestamps\n\
         --runtime                  Use the local DataStream executor (small inputs)\n\
         --help                     Show this message"
    );
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::parse_args;

    #[test]
    fn parses_input_output_history_and_smoke_limit_options() {
        let config = parse_args([
            "--input".to_owned(),
            "input.csv".to_owned(),
            "--output-dir=out".to_owned(),
            "--max-records".to_owned(),
            "100".to_owned(),
            "--runtime".to_owned(),
            "--travel-time-encoding".to_owned(),
            "one-based".to_owned(),
            "--pace".to_owned(),
            "--legacy-validator-compat".to_owned(),
        ])
        .unwrap();

        assert_eq!(config.input_path, PathBuf::from("input.csv"));
        assert_eq!(config.output_dir, PathBuf::from("out"));
        assert_eq!(config.max_records, Some(100));
        assert!(config.use_local_runtime);
        assert!(config.pace_input);
        assert!(config.legacy_validator_compat);
        assert!(!config.zero_based_travel_time);
    }
}
