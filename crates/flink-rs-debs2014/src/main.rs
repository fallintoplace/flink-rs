// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;
use std::path::PathBuf;

use flink_rs_debs2014::{DebsConfig, run_debs2014};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    let report = run_debs2014(&config)?;
    println!(
        "benchmark,input_records,load_records,prediction_rows,outlier_rows,elapsed_ms,records_per_second,checksum"
    );
    println!(
        "debs2014-smart-homes,{},{},{},{},{},{:.2},{:016x}",
        report.input_records,
        report.load_records,
        report.prediction_rows,
        report.outlier_rows,
        report.elapsed.as_millis(),
        report.input_records as f64 / report.elapsed.as_secs_f64().max(f64::EPSILON),
        report.checksum,
    );
    Ok(())
}

fn parse_args(arguments: impl IntoIterator<Item = String>) -> Result<DebsConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = DebsConfig::default();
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
            "--max-records" => config.max_records = value.parse()?,
            "--days" => config.generated_days = value.parse()?,
            "--houses" => config.generated_houses = value.parse()?,
            "--plugs-per-house" => config.generated_plugs_per_house = value.parse()?,
            "--interval-seconds" => config.generated_interval_seconds = value.parse()?,
            "--query" => match value.as_str() {
                "all" => {
                    config.run_prediction = true;
                    config.run_outliers = true;
                }
                "prediction" => {
                    config.run_prediction = true;
                    config.run_outliers = false;
                }
                "outliers" => {
                    config.run_prediction = false;
                    config.run_outliers = true;
                }
                _ => return Err("--query expects all, prediction, or outliers".into()),
            },
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }
    Ok(config)
}

fn print_help() {
    println!(
        "Run DEBS 2014 Smart Homes with flink-rs.\n\
         \n\
         Usage: cargo run --release -p flink-rs-debs2014 -- [OPTIONS]\n\
         \n\
         Defaults: both queries, 2 generated days, 2 houses, 2 plugs per house.\n\
         \n\
         Options:\n\
         --input <path>             DEBS seven-column CSV input\n\
         --max-records <count>      Input row cap (default: 100000)\n\
         --days <count>             Generated days (default: 2)\n\
         --houses <count>           Generated houses (default: 2)\n\
         --plugs-per-house <count>  Generated plugs (default: 2)\n\
         --interval-seconds <sec>   Generated sample spacing (default: 30)\n\
         --query all|prediction|outliers\n\
         --help                     Show this message"
    );
}
