// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord, Watermark};
use std::collections::HashMap;
use std::sync::Arc;

use super::parse_event;
use super::{PipelineCounters, build_query};
use crate::YsbConfig;
use crate::runner::campaign_table;

#[test]
fn pipeline_counts_views_by_campaign_and_accepts_late_window_updates() {
    let config = YsbConfig {
        event_count: 0,
        window_size_ms: 10_000,
        early_update_interval_ms: 1,
        allowed_lateness_ms: 5_000,
        ..YsbConfig::default()
    };
    let environment = ExecutionEnvironment::new();
    let input = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-0", "view", 100),
            100,
        )),
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-1", "click", 200),
            200,
        )),
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-10", "view", 300),
            300,
        )),
        StreamElement::Watermark(Watermark::new(9_999)),
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-2", "view", 400),
            400,
        )),
        StreamElement::Record(StreamRecord::with_timestamp(
            event("unknown-ad", "view", 500),
            500,
        )),
        StreamElement::Watermark(Watermark::new(14_999)),
        StreamElement::Watermark(Watermark::MAX),
    ]);
    let counters = PipelineCounters::new();
    let results = build_query(
        input,
        &config,
        Arc::new(campaign_table(100, 10).unwrap()),
        None,
        None,
        &counters,
    )
    .unwrap()
    .collect();

    environment.execute().unwrap();

    let results = results.values().unwrap();
    let by_campaign = results
        .iter()
        .map(|result| (result.campaign_id.as_str(), result.count))
        .collect::<HashMap<_, _>>();
    assert_eq!(by_campaign.get("campaign-0"), Some(&2));
    assert_eq!(by_campaign.get("campaign-1"), Some(&1));
    assert_eq!(by_campaign.values().sum::<u64>(), 3);
    assert_eq!(
        counters
            .view_events
            .load(std::sync::atomic::Ordering::Relaxed),
        4
    );
    assert_eq!(
        counters
            .campaign_hits
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
    assert_eq!(
        counters
            .campaign_misses
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

#[test]
fn pipeline_drops_events_after_the_allowed_lateness_cleanup_time() {
    let config = YsbConfig {
        event_count: 0,
        window_size_ms: 10_000,
        early_update_interval_ms: 1,
        allowed_lateness_ms: 1_000,
        ..YsbConfig::default()
    };
    let environment = ExecutionEnvironment::new();
    let input = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-0", "view", 100),
            100,
        )),
        StreamElement::Watermark(Watermark::new(11_000)),
        StreamElement::Record(StreamRecord::with_timestamp(
            event("ad-1", "view", 200),
            200,
        )),
        StreamElement::Watermark(Watermark::MAX),
    ]);
    let counters = PipelineCounters::new();
    let results = build_query(
        input,
        &config,
        Arc::new(campaign_table(100, 10).unwrap()),
        None,
        None,
        &counters,
    )
    .unwrap()
    .collect();

    environment.execute().unwrap();

    let results = results.values().unwrap();
    assert!(!results.is_empty());
    assert!(results.iter().all(|record| record.count == 1));
    assert_eq!(
        counters
            .campaign_hits
            .load(std::sync::atomic::Ordering::Relaxed),
        2
    );
}

#[test]
fn empty_input_emits_no_campaign_windows() {
    let config = YsbConfig {
        event_count: 0,
        early_update_interval_ms: 1,
        ..YsbConfig::default()
    };
    let environment = ExecutionEnvironment::new();
    let input = environment.from_elements([StreamElement::Watermark(Watermark::MAX)]);
    let output = build_query(
        input,
        &config,
        Arc::new(campaign_table(100, 10).unwrap()),
        None,
        None,
        &PipelineCounters::new(),
    )
    .unwrap()
    .collect();

    environment.execute().unwrap();

    assert!(output.values().unwrap().is_empty());
}

#[test]
fn parser_rejects_invalid_json_and_non_numeric_event_time() {
    assert!(parse_event("not-json").is_err());
    assert!(parse_event(r#"{"ad_id":"ad-0","event_type":"view","event_time":"now"}"#).is_err());
}

fn event(ad_id: &str, event_type: &str, timestamp: i64) -> String {
    format!(
        "{{\"user_id\":\"user-0\",\"page_id\":\"page-0\",\
         \"ad_id\":\"{ad_id}\",\"ad_type\":\"banner78\",\
         \"event_type\":\"{event_type}\",\"event_time\":\"{timestamp}\",\
         \"ip_address\":\"1.2.3.4\"}}"
    )
}
