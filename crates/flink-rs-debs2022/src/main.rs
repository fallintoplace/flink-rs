// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;
use std::path::PathBuf;

use flink_rs_debs2022::{DebsConfig, run_debs2022};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    config.validate()?;
    let report = run_debs2022(&config)?;

    println!(
        "benchmark,input_rows,priced_events,output_windows,crossover_events,elapsed_ms,input_rows_per_second,checksum"
    );
    println!(
        "debs-2022,{},{},{},{},{},{:.2},{:016x}",
        report.input_rows,
        report.priced_events,
        report.output_windows,
        report.crossover_events,
        report.elapsed.as_millis(),
        report.input_rows_per_second,
        report.checksum
    );
    Ok(())
}

fn parse_args(arguments: impl IntoIterator<Item = String>) -> Result<DebsConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = DebsConfig::default();

    while let Some(argument) = arguments.next() {
        if argument == "--help" || argument == "-h" {
            print_help();
            std::process::exit(0);
        }
        let (option, inline_value) = match argument.split_once('=') {
            Some((option, value)) => (option.to_owned(), Some(value.to_owned())),
            None => (argument, None),
        };
        let value = match inline_value {
            Some(value) => value,
            None => arguments
                .next()
                .ok_or_else(|| format!("missing value for {option}"))?,
        };
        match option.as_str() {
            "--input" => config.input_files.push(PathBuf::from(value)),
            "--limit" => config.max_input_rows = Some(value.parse()?),
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }

    Ok(config)
}

fn print_help() {
    println!(
        "Run the offline DEBS 2022 market-data workload with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-debs2022 --release -- --input <file.csv> [OPTIONS]\n\
         \n\
         Options:\n\
         --input <path>  Official DEBS CSV file. Repeat for multiple days.\n\
         --limit <rows>  Stop after this many CSV data rows across all files.\n\
         --help          Show this message"
    );
}

#[cfg(test)]
mod tests {
    use super::parse_args;

    #[test]
    fn parses_multiple_files_and_an_optional_row_limit() {
        let config = parse_args([
            "--input=day-08.csv".to_owned(),
            "--input".to_owned(),
            "day-09.csv".to_owned(),
            "--limit=1000".to_owned(),
        ])
        .unwrap();

        assert_eq!(config.input_files.len(), 2);
        assert_eq!(config.input_files[0].to_str(), Some("day-08.csv"));
        assert_eq!(config.input_files[1].to_str(), Some("day-09.csv"));
        assert_eq!(config.max_input_rows, Some(1_000));
    }

    #[test]
    fn rejects_unknown_options_and_missing_values() {
        assert!(parse_args(["--unknown".to_owned()]).is_err());
        assert!(parse_args(["--input".to_owned()]).is_err());
    }
}
