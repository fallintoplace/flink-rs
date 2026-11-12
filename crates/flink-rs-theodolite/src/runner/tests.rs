// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{
    FormattedOutput, Measurement, OutputMetrics, TheodoliteConfig, TheodoliteRunError,
    TheodoliteWorkload, bucket_upper_bound, build_workload, latency_bucket, run_theodolite,
};

#[test]
fn parses_each_workload_name() {
    assert_eq!(
        TheodoliteWorkload::parse("1").unwrap(),
        TheodoliteWorkload::Uc1
    );
    assert_eq!(
        TheodoliteWorkload::parse("uc2").unwrap(),
        TheodoliteWorkload::Uc2
    );
    assert_eq!(
        TheodoliteWorkload::parse("UC3").unwrap(),
        TheodoliteWorkload::Uc3
    );
    assert_eq!(
        TheodoliteWorkload::parse("4").unwrap(),
        TheodoliteWorkload::Uc4
    );
    assert!(TheodoliteWorkload::parse("uc5").is_err());
}

#[test]
fn validates_source_rate_and_sensor_count() {
    let config = TheodoliteConfig {
        load_target_hz: 0,
        ..TheodoliteConfig::default()
    };
    assert!(matches!(
        config.validate(),
        Err(TheodoliteRunError::InvalidConfig(_))
    ));

    let config = TheodoliteConfig {
        sensor_count: 0,
        ..TheodoliteConfig::default()
    };
    assert!(matches!(
        config.validate(),
        Err(TheodoliteRunError::InvalidConfig(_))
    ));
}

#[test]
fn validates_windows_only_for_windowed_workloads() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc1,
        window_size_ms: 0,
        ..TheodoliteConfig::default()
    };
    assert!(config.validate().is_ok());

    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc2,
        window_size_ms: 0,
        ..config
    };
    assert!(matches!(
        config.validate(),
        Err(TheodoliteRunError::InvalidConfig(_))
    ));
}

#[test]
fn validates_uc3_timezone_and_advance_bounds() {
    let mut config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc3,
        utc_offset_minutes: 841,
        ..TheodoliteConfig::default()
    };
    assert!(config.validate().is_err());
    config.utc_offset_minutes = -840;
    assert!(config.validate().is_ok());
    config.window_advance_ms = 0;
    assert!(config.validate().is_err());
    config.window_advance_ms = 1;
    config.trigger_interval_ms = 0;
    assert!(config.validate().is_err());
}

#[test]
fn validates_uc4_hierarchy_limits() {
    let mut config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc4,
        hierarchy_levels: 0,
        ..TheodoliteConfig::default()
    };
    assert!(config.validate().is_err());
    config.hierarchy_levels = 33;
    assert!(config.validate().is_err());
    config.hierarchy_levels = 1;
    config.branching_factor = 0;
    assert!(config.validate().is_err());
}

#[test]
fn validates_timestamp_and_pacing_duration_overflow() {
    let config = TheodoliteConfig {
        event_count: usize::MAX,
        load_target_hz: 1,
        paced: true,
        ..TheodoliteConfig::default()
    };
    assert!(matches!(
        config.validate(),
        Err(TheodoliteRunError::InvalidConfig(_))
    ));
}

#[test]
fn latency_buckets_return_upper_bounds_at_power_edges() {
    assert_eq!(latency_bucket(0), 0);
    assert_eq!(latency_bucket(1), 1);
    assert_eq!(latency_bucket(2), 2);
    assert_eq!(latency_bucket(3), 2);
    assert_eq!(bucket_upper_bound(0), 0);
    assert_eq!(bucket_upper_bound(1), 1);
    assert_eq!(bucket_upper_bound(2), 3);
    assert_eq!(bucket_upper_bound(64), u64::MAX);
}

#[test]
fn maximum_latency_fits_the_last_histogram_bucket() {
    let mut metrics = OutputMetrics::default();
    metrics.record(&FormattedOutput {
        json: "max-latency".to_owned(),
        latency_ms: u64::MAX,
    });

    assert_eq!(metrics.max_latency_ms, u64::MAX);
    assert_eq!(metrics.percentile_upper_bound(95), u64::MAX);
}

#[test]
fn histogram_reports_percentiles_as_upper_bounds() {
    let mut latency_buckets = [0; 65];
    latency_buckets[1] = 1;
    latency_buckets[2] = 2;
    latency_buckets[4] = 1;
    let metrics = OutputMetrics {
        latency_count: 4,
        latency_buckets,
        ..OutputMetrics::default()
    };
    assert_eq!(metrics.percentile_upper_bound(50), 3);
    assert_eq!(metrics.percentile_upper_bound(95), 15);
}

#[test]
fn uc1_runs_one_output_per_input_and_checksums_results() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc1,
        event_count: 8,
        sensor_count: 2,
        load_target_hz: 1_000_000,
        paced: false,
        ..TheodoliteConfig::default()
    };
    let report = run_theodolite(&config).unwrap();
    assert_eq!(report.input_events, 8);
    assert_eq!(report.output_records, 8);
    assert_ne!(report.checksum, 0);
}

#[test]
fn uc2_emits_one_window_statistic_per_sensor() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc2,
        event_count: 10,
        sensor_count: 2,
        load_target_hz: 1_000_000,
        paced: false,
        window_size_ms: 1_000,
        ..TheodoliteConfig::default()
    };
    let report = run_theodolite(&config).unwrap();
    assert_eq!(report.input_events, 10);
    assert_eq!(report.output_records, 2);
    assert_ne!(report.checksum, 0);
}

#[test]
fn uc3_sliding_windows_share_one_sensor_hour_key() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc3,
        event_count: 3,
        sensor_count: 1,
        load_target_hz: 1,
        paced: false,
        window_size_ms: 2 * 60 * 60 * 1_000,
        window_advance_ms: 60 * 60 * 1_000,
        ..TheodoliteConfig::default()
    };
    let report = run_theodolite(&config).unwrap();
    assert_eq!(report.output_records, 2);
}

#[test]
fn uc3_applies_timezone_offset_before_extracting_hour() {
    let base = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc3,
        event_count: 1,
        sensor_count: 1,
        load_target_hz: 1_000_000,
        paced: false,
        window_size_ms: 60_000,
        window_advance_ms: 60_000,
        ..TheodoliteConfig::default()
    };
    let utc = run_theodolite(&base).unwrap();
    let local = run_theodolite(&TheodoliteConfig {
        utc_offset_minutes: 60,
        ..base
    })
    .unwrap();
    assert_eq!(utc.output_records, 1);
    assert_eq!(local.output_records, 1);
    assert_ne!(utc.checksum, local.checksum);
}

#[test]
fn uc3_processing_time_trigger_emits_before_event_time_window_close() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::time::Instant;

    use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord};

    let current_time = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&current_time);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock.fetch_add(1_000, Ordering::SeqCst)
    });
    let input = environment.from_elements((0..8).map(|timestamp_ms| {
        StreamElement::Record(StreamRecord::with_timestamp(
            Measurement {
                sensor_id: 1,
                timestamp_ms,
                value_w: timestamp_ms as f64,
                created_at: Instant::now(),
            },
            timestamp_ms,
        ))
    }));
    let output = build_workload(
        input,
        &TheodoliteConfig {
            workload: TheodoliteWorkload::Uc3,
            event_count: 8,
            sensor_count: 1,
            paced: false,
            window_size_ms: 10_000,
            window_advance_ms: 10_000,
            trigger_interval_ms: 2,
            ..TheodoliteConfig::default()
        },
    )
    .unwrap();
    let updates = Arc::new(AtomicUsize::new(0));
    let updates_sink = Arc::clone(&updates);
    output.sink(move |_| {
        updates_sink.fetch_add(1, Ordering::SeqCst);
        Ok::<(), String>(())
    });

    environment.execute().unwrap();

    let update_count = updates.load(Ordering::SeqCst);
    assert!(update_count > 1);
    assert!(
        update_count < 16,
        "missed ticks were replayed: {update_count}"
    );
}

#[test]
fn uc3_processing_trigger_stops_rescheduling_at_window_end() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::time::Instant;

    use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord};

    let current_time = Arc::new(AtomicI64::new(0));
    let clock = Arc::clone(&current_time);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock.fetch_add(1, Ordering::SeqCst)
    });
    let input = environment.from_elements((0..100).map(|_| {
        StreamElement::Record(StreamRecord::with_timestamp(
            Measurement {
                sensor_id: 1,
                timestamp_ms: 0,
                value_w: 1.0,
                created_at: Instant::now(),
            },
            0,
        ))
    }));
    let output = build_workload(
        input,
        &TheodoliteConfig {
            workload: TheodoliteWorkload::Uc3,
            event_count: 100,
            sensor_count: 1,
            paced: false,
            window_size_ms: 1,
            window_advance_ms: 1,
            trigger_interval_ms: 2,
            ..TheodoliteConfig::default()
        },
    )
    .unwrap();
    let updates = Arc::new(AtomicUsize::new(0));
    let updates_sink = Arc::clone(&updates);
    output.sink(move |_| {
        updates_sink.fetch_add(1, Ordering::SeqCst);
        Ok::<(), String>(())
    });

    environment.execute().unwrap();

    assert_eq!(updates.load(Ordering::SeqCst), 2);
}

#[test]
fn uc4_fanout_emits_one_aggregate_for_each_nonempty_ancestor_group() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc4,
        event_count: 16,
        sensor_count: 16,
        load_target_hz: 1_000_000,
        paced: false,
        hierarchy_levels: 2,
        branching_factor: 4,
        window_size_ms: 1_000,
        ..TheodoliteConfig::default()
    };
    let report = run_theodolite(&config).unwrap();
    assert_eq!(report.output_records, 5);
}

#[test]
fn uc4_supports_one_level_and_single_sensor() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc4,
        event_count: 1,
        sensor_count: 1,
        load_target_hz: 1_000_000,
        paced: false,
        hierarchy_levels: 1,
        branching_factor: 1,
        ..TheodoliteConfig::default()
    };
    assert_eq!(run_theodolite(&config).unwrap().output_records, 1);
}

#[test]
fn empty_runs_produce_no_sink_records_for_every_workload() {
    for workload in [
        TheodoliteWorkload::Uc1,
        TheodoliteWorkload::Uc2,
        TheodoliteWorkload::Uc3,
        TheodoliteWorkload::Uc4,
    ] {
        let config = TheodoliteConfig {
            workload,
            event_count: 0,
            paced: false,
            ..TheodoliteConfig::default()
        };
        let report = run_theodolite(&config).unwrap();
        assert_eq!(report.input_events, 0);
        assert_eq!(report.output_records, 0);
    }
}
