// SPDX-License-Identifier: MIT OR Apache-2.0

use std::error::Error;

use flink_rs_ysb::{YsbConfig, run_ysb};

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let config = parse_args(std::env::args().skip(1))?;
    config.validate()?;
    let report = run_ysb(&config)?;

    println!(
        "benchmark,input_events,view_events,matched_views,unmatched_views,output_windows,sink_updates,counted_views,elapsed_ms,input_events_per_second,average_latency_ms,p50_latency_ms,p95_latency_ms,max_latency_ms,checksum,redis_namespace"
    );
    println!(
        "ysb,{},{},{},{},{},{},{},{},{:.2},{:.2},{},{},{},{:016x},{}",
        report.input_events,
        report.view_events,
        report.matched_views,
        report.unmatched_views,
        report.output_windows,
        report.sink_updates,
        report.counted_views,
        report.elapsed.as_millis(),
        report.input_events_per_second,
        report.average_latency_ms,
        report.p50_latency_ms,
        report.p95_latency_ms,
        report.max_latency_ms,
        report.checksum,
        report.redis_namespace.as_deref().unwrap_or("local-memory")
    );
    Ok(())
}

fn parse_args(arguments: impl IntoIterator<Item = String>) -> Result<YsbConfig, Box<dyn Error>> {
    let mut arguments = arguments.into_iter();
    let mut config = YsbConfig::default();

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
            "--load" => config.load_target_hz = value.parse()?,
            "--window-ms" => config.window_size_ms = value.parse()?,
            "--early-update-ms" => config.early_update_interval_ms = value.parse()?,
            "--allowed-lateness-ms" => config.allowed_lateness_ms = value.parse()?,
            "--campaigns" => config.campaign_count = value.parse()?,
            "--ads-per-campaign" => config.ads_per_campaign = value.parse()?,
            "--redis-url" => config.redis_url = Some(value),
            _ => return Err(format!("unknown option {option:?}").into()),
        }
    }

    Ok(config)
}

fn print_help() {
    println!(
        "Run the Yahoo advertising workload with flink-rs.\n\
         \n\
         Usage: cargo run -p flink-rs-ysb --release -- [OPTIONS]\n\
         \n\
         Defaults: 240000 events at 1000 events/second (240 seconds).\n\
         \n\
         Options:\n\
         --events <count>             Generated events (default: 240000)\n\
         --load <events-per-second>   Target source rate (default: 1000)\n\
         --window-ms <millis>         Event-time window size (default: 10000)\n\
         --early-update-ms <millis>   Early result update interval (default: 1000)\n\
         --allowed-lateness-ms <ms>   Late update retention (default: 0)\n\
         --campaigns <count>          Campaign count (default: 100)\n\
         --ads-per-campaign <count>   Ads per campaign (default: 10)\n\
         --redis-url <url>            Use Redis for lookup and result updates\n\
         --help                       Show this message"
    );
}

#[cfg(test)]
mod tests {
    use super::parse_args;

    #[test]
    fn parses_workload_rate_duration_and_redis_url() {
        let config = parse_args([
            "--events=12000".to_owned(),
            "--load".to_owned(),
            "2000".to_owned(),
            "--redis-url".to_owned(),
            "redis://127.0.0.1/".to_owned(),
        ])
        .unwrap();

        assert_eq!(config.event_count, 12_000);
        assert_eq!(config.load_target_hz, 2_000);
        assert_eq!(config.redis_url.as_deref(), Some("redis://127.0.0.1/"));
    }

    #[test]
    fn rejects_unknown_options() {
        assert!(parse_args(["--unsupported".to_owned()]).is_err());
    }
}
