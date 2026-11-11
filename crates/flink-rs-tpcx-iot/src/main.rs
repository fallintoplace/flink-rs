// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;

use flink_rs_tpcx_iot::{TpcxIotConfig, run_tpcx_iot};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    config.validate()?;
    let report = run_tpcx_iot(&config)?;

    println!(
        "benchmark,endpoint,input_events,elapsed_ms,records_per_second,verified_rows,window_queries,window_records_read,window_values_read,max_query_latency_ms,expected_value_sum,run_id,official_tpcx_result"
    );
    for database in &report.databases {
        println!(
            "tpcx_iot_style,{},{},{},{:.2},{},{},{},{:.0},{},{},{},false",
            csv_field(&database.endpoint),
            report.input_events,
            report.elapsed.as_millis(),
            report.records_per_second,
            database.verified_rows,
            database.window_queries,
            database.window_records_read,
            database.window_values_read,
            database.max_query_latency_ms,
            report.expected_value_sum,
            report.run_id
        );
    }
    Ok(())
}

fn parse_args(
    arguments: impl IntoIterator<Item = String>,
) -> Result<TpcxIotConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = TpcxIotConfig::default();
    let mut database_url_overridden = false;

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
            "--events" => config.event_count = value.parse()?,
            "--batch-size" => config.batch_size = value.parse()?,
            "--workers" => config.worker_count = value.parse()?,
            "--query-every-batches" => config.query_every_batches = value.parse()?,
            "--db-url" => {
                if !database_url_overridden {
                    config.db_urls.clear();
                    database_url_overridden = true;
                }
                config.db_urls.push(value);
            }
            "--table" => config.table_name = value,
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }

    Ok(config)
}

fn print_help() {
    println!(
        "Run the local TPCx-IoT-style workload with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-tpcx-iot --release -- [OPTIONS]\n\
         \n\
         Defaults: 20000 records, 4 workers, and Machbase Neo at ports 5654 and 5655.\n\
         \n\
         Options:\n\
         --events <count>              Number of generated 1 KB records (max: 20000000)\n\
         --batch-size <count>          Rows per write request (default: 250; buffer cap: 256 MiB)\n\
         --workers <count>             Concurrent local jobs, 2 to 256 (default: 4)\n\
         --query-every-batches <count> Run both 5-second queries after this many batches\n\
         --db-url <http-url>           Database endpoint; repeat at least twice\n\
         --table <name>                TAGDATA table (default: FLINK_RS_TPCX_IOT)\n\
         --help                        Show this message\n\
         \n\
         This reports a local workload result, not an official TPCx-IoT result."
    );
}

fn csv_field(value: &str) -> String {
    if value
        .bytes()
        .any(|byte| matches!(byte, b',' | b'"' | b'\r' | b'\n'))
    {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::parse_args;

    #[test]
    fn parses_workload_options_and_repeated_endpoints() {
        let config = parse_args([
            "--events=900".to_owned(),
            "--batch-size".to_owned(),
            "30".to_owned(),
            "--workers".to_owned(),
            "3".to_owned(),
            "--query-every-batches=2".to_owned(),
            "--db-url".to_owned(),
            "http://127.0.0.1:5654".to_owned(),
            "--db-url=http://127.0.0.1:5655".to_owned(),
            "--table".to_owned(),
            "SENSOR_DATA".to_owned(),
        ])
        .unwrap();

        assert_eq!(config.event_count, 900);
        assert_eq!(config.batch_size, 30);
        assert_eq!(config.worker_count, 3);
        assert_eq!(config.query_every_batches, 2);
        assert_eq!(
            config.db_urls,
            ["http://127.0.0.1:5654", "http://127.0.0.1:5655"]
        );
        assert_eq!(config.table_name, "SENSOR_DATA");
    }

    #[test]
    fn rejects_missing_values_unknown_options_and_bad_numbers() {
        assert!(parse_args(["--events".to_owned()]).is_err());
        assert!(parse_args(["--not-an-option".to_owned()]).is_err());
        assert!(parse_args(["--events=nope".to_owned()]).is_err());
    }
}
