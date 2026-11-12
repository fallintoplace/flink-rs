// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{YsbConfig, YsbRunError, run_ysb};

fn has_invalid_config(config: &YsbConfig) -> bool {
    matches!(config.validate(), Err(YsbRunError::InvalidConfig(_)))
}

#[test]
fn defaults_and_empty_input_are_valid() {
    assert!(YsbConfig::default().validate().is_ok());
    assert!(
        YsbConfig {
            event_count: 0,
            ..YsbConfig::default()
        }
        .validate()
        .is_ok()
    );
}

#[test]
fn rejects_nonpositive_rates_windows_and_early_updates() {
    assert!(has_invalid_config(&YsbConfig {
        load_target_hz: 0,
        ..YsbConfig::default()
    }));
    for window_size_ms in [0, -1] {
        assert!(has_invalid_config(&YsbConfig {
            window_size_ms,
            ..YsbConfig::default()
        }));
    }
    for early_update_interval_ms in [0, -1] {
        assert!(has_invalid_config(&YsbConfig {
            early_update_interval_ms,
            ..YsbConfig::default()
        }));
    }
}

#[test]
fn rejects_negative_lateness_and_empty_campaign_tables() {
    assert!(has_invalid_config(&YsbConfig {
        allowed_lateness_ms: -1,
        ..YsbConfig::default()
    }));
    assert!(has_invalid_config(&YsbConfig {
        campaign_count: 0,
        ..YsbConfig::default()
    }));
    assert!(has_invalid_config(&YsbConfig {
        ads_per_campaign: 0,
        ..YsbConfig::default()
    }));
}

#[test]
fn rejects_campaign_table_and_event_schedule_overflow() {
    assert!(has_invalid_config(&YsbConfig {
        campaign_count: u64::MAX,
        ads_per_campaign: 2,
        ..YsbConfig::default()
    }));
    if usize::BITS >= 64 {
        assert!(has_invalid_config(&YsbConfig {
            event_count: usize::MAX,
            load_target_hz: 1,
            ..YsbConfig::default()
        }));
        assert!(has_invalid_config(&YsbConfig {
            event_count: usize::try_from(20_000_000_000_u64).unwrap(),
            load_target_hz: 1,
            ..YsbConfig::default()
        }));
    }
}

#[test]
fn end_to_end_report_counts_only_generated_views() {
    let config = YsbConfig {
        event_count: 30,
        load_target_hz: 1_000_000,
        ..YsbConfig::default()
    };

    let report = run_ysb(&config).unwrap();

    assert_eq!(report.input_events, 30);
    assert_eq!(report.view_events, 10);
    assert_eq!(report.matched_views, 10);
    assert_eq!(report.unmatched_views, 0);
    assert_eq!(report.counted_views, 10);
    assert!(report.output_windows > 0);
    assert!(report.sink_updates >= report.output_windows as u64);
}

#[test]
fn campaign_table_rejects_unallocatable_capacity() {
    assert!(super::campaign_table(u64::MAX, 1).is_err());
}

#[test]
fn latency_percentiles_use_nearest_rank_for_small_samples() {
    let metrics = super::SinkMetrics {
        latencies_ms: (1..=19).collect(),
        ..super::SinkMetrics::default()
    };

    let (_, p50, p95, maximum) = metrics.latency_summary();

    assert_eq!(p50, 10);
    assert_eq!(p95, 19);
    assert_eq!(maximum, 19);
}
