// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;

use flink_rs_theodolite::{TheodoliteConfig, TheodoliteWorkload, run_theodolite};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    config.validate()?;
    let report = run_theodolite(&config)?;

    println!(
        "benchmark,workload,input_events,output_records,elapsed_ms,input_events_per_second,average_latency_ms,p50_latency_ms_upper_bound,p95_latency_ms_upper_bound,max_latency_ms,checksum"
    );
    println!(
        "theodolite,{},{},{},{},{:.2},{:.2},{},{},{},{:016x}",
        report.workload.as_str(),
        report.input_events,
        report.output_records,
        report.elapsed.as_millis(),
        report.input_events_per_second,
        report.average_latency_ms,
        report.p50_latency_ms_upper_bound,
        report.p95_latency_ms_upper_bound,
        report.max_latency_ms,
        report.checksum
    );
    Ok(())
}

fn parse_args(
    arguments: impl IntoIterator<Item = String>,
) -> Result<TheodoliteConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = TheodoliteConfig::default();

    while let Some(argument) = arguments.next() {
        if argument == "--help" || argument == "-h" {
            print_help();
            std::process::exit(0);
        }
        if argument == "--no-pace" {
            config.paced = false;
            continue;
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
            "--uc" => config.workload = TheodoliteWorkload::parse(&value)?,
            "--events" => config.event_count = value.parse()?,
            "--load" => config.load_target_hz = value.parse()?,
            "--sensors" => config.sensor_count = value.parse()?,
            "--window-ms" => config.window_size_ms = value.parse()?,
            "--slide-ms" => config.window_advance_ms = value.parse()?,
            "--trigger-interval-ms" => config.trigger_interval_ms = value.parse()?,
            "--utc-offset-minutes" => config.utc_offset_minutes = value.parse()?,
            "--hierarchy-levels" => config.hierarchy_levels = value.parse()?,
            "--branching-factor" => config.branching_factor = value.parse()?,
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }

    Ok(config)
}

fn print_help() {
    println!(
        "Run one local Theodolite workload shape with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-theodolite --release -- [OPTIONS]\n\
         \n\
         Defaults: UC2, 10000 events, 1000 events/second, 1000 sensors.\n\
         \n\
         Options:\n\
         --uc <1|2|3|4>                Workload (default: 2)\n\
         --events <count>              Generated measurements (default: 10000)\n\
         --load <events-per-second>    Source and logical timestamp rate (default: 1000)\n\
         --no-pace                     Run the deterministic source as fast as possible\n\
         --sensors <count>             Sensor identifier count (default: 1000)\n\
         --window-ms <milliseconds>    UC2/UC3/UC4 window size (default: 60000)\n\
         --slide-ms <milliseconds>     UC3 window advance (default: 10000)\n\
         --trigger-interval-ms <ms>    UC3 early output interval (default: 1000)\n\
         --utc-offset-minutes <mins>   Fixed UTC offset for UC3 (default: 0)\n\
         --hierarchy-levels <count>    UC4 ancestor levels (default: 3)\n\
         --branching-factor <count>    UC4 children per group (default: 4)\n\
         --help                        Show this message"
    );
}

#[cfg(test)]
mod tests {
    use super::parse_args;
    use flink_rs_theodolite::TheodoliteWorkload;

    #[test]
    fn parses_workload_size_rate_and_ancestor_settings() {
        let config = parse_args([
            "--uc=4".to_owned(),
            "--events".to_owned(),
            "1200".to_owned(),
            "--load=2000".to_owned(),
            "--sensors".to_owned(),
            "30".to_owned(),
            "--hierarchy-levels=2".to_owned(),
            "--trigger-interval-ms".to_owned(),
            "250".to_owned(),
            "--no-pace".to_owned(),
        ])
        .unwrap();

        assert_eq!(config.workload, TheodoliteWorkload::Uc4);
        assert_eq!(config.event_count, 1_200);
        assert_eq!(config.load_target_hz, 2_000);
        assert_eq!(config.sensor_count, 30);
        assert_eq!(config.hierarchy_levels, 2);
        assert_eq!(config.trigger_interval_ms, 250);
        assert!(!config.paced);
    }

    #[test]
    fn rejects_unknown_options_and_missing_values() {
        assert!(parse_args(["--unknown".to_owned()]).is_err());
        assert!(parse_args(["--events".to_owned()]).is_err());
    }
}
