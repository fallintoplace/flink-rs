// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{AdviceKind, EmaProcessor, MarketEvent, WindowPrice, WindowPriceFunction};
use flink_rs_streaming::AggregateFunction;

fn price(symbol: &str, start: i64, close: f64) -> WindowPrice {
    WindowPrice {
        symbol: symbol.to_owned(),
        window_start_ms: start,
        window_end_ms: start + 300_000,
        price: close,
    }
}

#[test]
fn window_aggregate_keeps_the_last_timestamp_and_source_order_on_ties() {
    let function = WindowPriceFunction;
    let mut accumulator = function.create_accumulator();
    accumulator = function.add(
        &MarketEvent {
            symbol: "ABC.FR".to_owned(),
            timestamp_ms: 20,
            submillisecond_tick: 9,
            price: 10.0,
            sequence: 1,
        },
        accumulator,
    );
    accumulator = function.add(
        &MarketEvent {
            symbol: "ABC.FR".to_owned(),
            timestamp_ms: 10,
            submillisecond_tick: 0,
            price: 2.0,
            sequence: 2,
        },
        accumulator,
    );
    accumulator = function.add(
        &MarketEvent {
            symbol: "ABC.FR".to_owned(),
            timestamp_ms: 20,
            submillisecond_tick: 9,
            price: 12.0,
            sequence: 3,
        },
        accumulator,
    );

    let result = function.get_result(&accumulator);
    assert_eq!(result.symbol, "ABC.FR");
    assert_eq!(result.price, 12.0);
}

#[test]
fn window_aggregate_uses_submillisecond_order_before_row_order() {
    let function = WindowPriceFunction;
    let mut accumulator = function.create_accumulator();
    accumulator = function.add(
        &MarketEvent {
            symbol: "ABC.FR".to_owned(),
            timestamp_ms: 20,
            submillisecond_tick: 8,
            price: 18.0,
            sequence: 1,
        },
        accumulator,
    );
    accumulator = function.add(
        &MarketEvent {
            symbol: "ABC.FR".to_owned(),
            timestamp_ms: 20,
            submillisecond_tick: 1,
            price: 11.0,
            sequence: 2,
        },
        accumulator,
    );

    assert_eq!(function.get_result(&accumulator).price, 18.0);
}

#[test]
fn emas_use_the_last_window_price_and_start_from_zero() {
    let mut processor = EmaProcessor::default();
    let result = processor.process(&price("ABC.FR", 0, 39.0));

    assert!((result.ema_38 - 2.0).abs() < f64::EPSILON);
    assert!((result.ema_100 - (78.0 / 101.0)).abs() < f64::EPSILON);
    assert_eq!(result.latest_advice.unwrap().kind, AdviceKind::Buy);
    assert_eq!(result.latest_advice.unwrap().timestamp_ms, 300_000);
}

#[test]
fn crossover_detection_keeps_only_the_last_three_advices_per_symbol() {
    let mut processor = EmaProcessor::default();
    let mut advice_count = 0;
    let mut last = None;
    for index in 0..500 {
        let closing_price = if index % 2 == 0 { 100.0 } else { 0.0 };
        let output =
            processor.process(&price("ABC.FR", i64::from(index) * 300_000, closing_price));
        advice_count += usize::from(output.latest_advice.is_some());
        last = Some(output);
    }

    let last = last.unwrap();
    assert!(advice_count > 3);
    assert_eq!(last.recent_advices.len(), 3);
    assert!(
        last.recent_advices
            .windows(2)
            .all(|pair| pair[0].timestamp_ms < pair[1].timestamp_ms)
    );
}

#[test]
fn different_symbols_keep_independent_ema_state() {
    let mut processor = EmaProcessor::default();
    let first = processor.process(&price("ABC.FR", 0, 39.0));
    let second = processor.process(&price("XYZ.NL", 0, 39.0));

    assert_eq!(first.ema_38, second.ema_38);
    assert_eq!(first.ema_100, second.ema_100);
    assert_eq!(first.recent_advices.len(), 1);
    assert_eq!(second.recent_advices.len(), 1);
}
