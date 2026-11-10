// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;
use std::path::PathBuf;

use flink_rs_nexmark::{NexmarkConfig, NexmarkQuery, run_query};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let (queries, config) = parse_args(std::env::args().skip(1))?;
    config.validate()?;

    println!("query,input,output,elapsed_ms,events_per_second,checksum");
    for query in queries {
        let report = run_query(query, &config)?;
        println!(
            "{},{},{},{},{:.2},{:016x}",
            report.query,
            report.input_events,
            report.output_records,
            report.elapsed.as_millis(),
            report.events_per_second,
            report.checksum
        );
        if let Some(path) = report.log_path {
            eprintln!("{} output={}", report.query, path.display());
        }
    }
    Ok(())
}

fn parse_args(
    arguments: impl IntoIterator<Item = String>,
) -> Result<(Vec<NexmarkQuery>, NexmarkConfig), Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut query_value = "0".to_owned();
    let mut config = NexmarkConfig::default();

    while let Some(argument) = arguments.next() {
        let (option, inline_value) = match argument.split_once('=') {
            Some((option, value)) => (option.to_owned(), Some(value.to_owned())),
            None => (argument, None),
        };
        if option == "--help" || option == "-h" {
            print_help();
            std::process::exit(0);
        }
        let value = match inline_value {
            Some(value) => value,
            None => arguments
                .next()
                .ok_or_else(|| format!("missing value for {option}"))?,
        };
        match option.as_str() {
            "--query" => query_value = value,
            "--events" => config.event_count = value.parse()?,
            "--window-ms" => {
                config.window_size_ms = value.parse()?;
                config.processing_time_window_ms = config.window_size_ms;
            }
            "--slide-ms" => config.sliding_period_ms = value.parse()?,
            "--session-gap-ms" => config.session_gap_ms = value.parse()?,
            "--processing-window-ms" => config.processing_time_window_ms = value.parse()?,
            "--output-dir" => config.output_dir = PathBuf::from(value),
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }

    let queries = if query_value.eq_ignore_ascii_case("all") {
        NexmarkQuery::ALL.to_vec()
    } else {
        vec![query_value.parse()?]
    };
    Ok((queries, config))
}

fn print_help() {
    println!(
        "Run numbered Nexmark queries with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-nexmark --release -- [OPTIONS]\n\
         \n\
         Options:\n\
         --query <0..12|all>       Query to run (default: 0)\n\
         --events <count>          Generated input records (default: 100000)\n\
         --window-ms <millis>      Q4-Q7 window and default Q12 window\n\
         --slide-ms <millis>       Q5 sliding period (default: 5000)\n\
         --session-gap-ms <millis> Q11 session gap (default: 10000)\n\
         --processing-window-ms <millis>  Q12 window size\n\
         --output-dir <path>       Q10 log directory (default: target/nexmark)\n\
         --help                    Show this message"
    );
}

#[cfg(test)]
mod tests {
    use super::parse_args;
    use flink_rs_nexmark::NexmarkQuery;

    #[test]
    fn parses_one_named_query_and_custom_event_count() {
        let (queries, config) = parse_args([
            "--query=q12".to_owned(),
            "--events".to_owned(),
            "500".to_owned(),
        ])
        .unwrap();

        assert_eq!(queries, vec![NexmarkQuery::Q12]);
        assert_eq!(config.event_count, 500);
    }

    #[test]
    fn parses_the_complete_numbered_suite() {
        let (queries, _) = parse_args(["--query".to_owned(), "all".to_owned()]).unwrap();

        assert_eq!(queries, NexmarkQuery::ALL);
    }
}
