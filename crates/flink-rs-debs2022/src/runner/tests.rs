// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::Arc;

use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord, Watermark};

use super::{DebsConfig, DebsRunError, OutputMetrics, build_query};
use crate::model::MarketEvent;

#[test]
fn validates_that_at_least_one_input_file_is_provided() {
    assert!(matches!(
        DebsConfig::default().validate(),
        Err(DebsRunError::InvalidConfig(_))
    ));
}

#[test]
fn query_aggregates_last_price_per_symbol_and_window_then_updates_emas() {
    let environment = ExecutionEnvironment::new();
    let input = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(
            MarketEvent {
                symbol: "ABC.FR".to_owned(),
                timestamp_ms: 1,
                submillisecond_tick: 0,
                price: 39.0,
                sequence: 0,
            },
            1,
        )),
        StreamElement::Record(StreamRecord::with_timestamp(
            MarketEvent {
                symbol: "ABC.FR".to_owned(),
                timestamp_ms: 2,
                submillisecond_tick: 0,
                price: 78.0,
                sequence: 1,
            },
            2,
        )),
        StreamElement::Record(StreamRecord::with_timestamp(
            MarketEvent {
                symbol: "ABC.FR".to_owned(),
                timestamp_ms: 300_001,
                submillisecond_tick: 0,
                price: 0.0,
                sequence: 2,
            },
            300_001,
        )),
        StreamElement::Watermark(Watermark::MAX),
    ]);
    let output = build_query(input).unwrap();
    let outputs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let outputs_sink = Arc::clone(&outputs);
    output.sink(move |record| {
        outputs_sink.lock().unwrap().push((
            record.window_start_ms,
            record.closing_price,
            record.ema_38,
            record.ema_100,
            record.latest_advice.map(|advice| advice.kind),
        ));
        Ok::<(), String>(())
    });

    environment.execute().unwrap();

    let outputs = outputs.lock().unwrap();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0].0, 0);
    assert_eq!(outputs[0].1, 78.0);
    assert!((outputs[0].2 - 4.0).abs() < f64::EPSILON);
    assert_eq!(outputs[0].4, Some(crate::model::AdviceKind::Buy));
    assert_eq!(outputs[1].0, 300_000);
    assert_eq!(outputs[1].1, 0.0);
    assert!(outputs[1].2 < outputs[0].2);
}

#[test]
fn output_checksum_starts_from_the_fnv_offset_basis() {
    let mut metrics = OutputMetrics::default();
    assert_eq!(metrics.checksum, 0);
    let output = crate::model::EmaProcessor::default().process(&crate::model::WindowPrice {
        symbol: "ABC.FR".to_owned(),
        window_start_ms: 0,
        window_end_ms: 300_000,
        price: 39.0,
    });
    metrics.record(&output);
    assert_eq!(metrics.output_windows, 1);
    assert_eq!(metrics.crossover_events, 1);
    assert_ne!(metrics.checksum, 0);
}
