// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;
use std::path::PathBuf;

use flink_rs_dspbench::{FraudConfig, run_fraud_detection};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    let report = run_fraud_detection(&config)?;
    println!(
        "benchmark,input_events,evaluated_sequences,fraud_alerts,elapsed_ms,input_events_per_second,checksum"
    );
    println!(
        "dspbench-fraud,{},{},{},{},{:.2},{:016x}",
        report.input_events,
        report.evaluated_sequences,
        report.alert_count,
        report.elapsed.as_millis(),
        report.input_events as f64 / report.elapsed.as_secs_f64().max(f64::EPSILON),
        report.checksum,
    );
    Ok(())
}

fn parse_args(arguments: impl IntoIterator<Item = String>) -> Result<FraudConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = FraudConfig::default();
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
            "--input" => config.input_path = Some(PathBuf::from(value)),
            "--events" => config.event_count = value.parse()?,
            "--max-records" => config.max_records = Some(value.parse()?),
            "--window-size" => config.sequence_window_size = value.parse()?,
            "--threshold" => config.threshold = value.parse()?,
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }
    Ok(config)
}

fn print_help() {
    println!(
        "Run the DSPBench fraud-detection workload with flink-rs.\n\
         \n\
         Usage: cargo run --release -p flink-rs-dspbench -- [OPTIONS]\n\
         \n\
         Defaults: 20000 deterministic generated transactions.\n\
         \n\
         Options:\n\
         --input <path>        DSPBench card,transaction,state CSV file\n\
         --events <count>      Generated transactions (default: 20000)\n\
         --max-records <count> Maximum rows consumed from --input\n\
         --window-size <count> States per local sequence (default: 5)\n\
         --threshold <score>   Alert threshold (default: 0.96)\n\
         --help                Show this message"
    );
}
