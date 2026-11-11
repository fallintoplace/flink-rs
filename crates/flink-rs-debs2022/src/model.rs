// SPDX-License-Identifier: MIT OR Apache-2.0
//! Window prices and the two DEBS 2022 market indicators.

use std::collections::{HashMap, VecDeque};

use flink_rs_streaming::{AggregateFunction, RichFlatMapFunction};

const WINDOW_SIZE_MS: i64 = 5 * 60 * 1_000;

pub(crate) struct MarketEvent {
    pub(crate) symbol: String,
    pub(crate) timestamp_ms: i64,
    /// The fourth CSV fractional-second digit, in tenths of one millisecond.
    pub(crate) submillisecond_tick: u8,
    pub(crate) price: f64,
    pub(crate) sequence: u64,
}

#[derive(Clone)]
pub(crate) struct WindowPrice {
    pub(crate) symbol: String,
    pub(crate) window_start_ms: i64,
    pub(crate) window_end_ms: i64,
    pub(crate) price: f64,
}

#[derive(Default)]
pub(crate) struct WindowPriceAccumulator {
    latest: Option<MarketEventValue>,
}

struct MarketEventValue {
    symbol: String,
    timestamp_ms: i64,
    submillisecond_tick: u8,
    price: f64,
    sequence: u64,
}

pub(crate) struct WindowPriceFunction;

impl AggregateFunction<MarketEvent, WindowPriceAccumulator, WindowPrice> for WindowPriceFunction {
    fn create_accumulator(&self) -> WindowPriceAccumulator {
        WindowPriceAccumulator::default()
    }

    fn add(
        &self,
        event: &MarketEvent,
        mut accumulator: WindowPriceAccumulator,
    ) -> WindowPriceAccumulator {
        let is_later = accumulator.latest.as_ref().is_none_or(|latest| {
            (
                event.timestamp_ms,
                event.submillisecond_tick,
                event.sequence,
            ) > (
                latest.timestamp_ms,
                latest.submillisecond_tick,
                latest.sequence,
            )
        });
        if is_later {
            accumulator.latest = Some(MarketEventValue {
                symbol: event.symbol.clone(),
                timestamp_ms: event.timestamp_ms,
                submillisecond_tick: event.submillisecond_tick,
                price: event.price,
                sequence: event.sequence,
            });
        }
        accumulator
    }

    fn get_result(&self, accumulator: &WindowPriceAccumulator) -> WindowPrice {
        let latest = accumulator
            .latest
            .as_ref()
            .expect("a fired DEBS window has at least one trade price");
        WindowPrice {
            symbol: latest.symbol.clone(),
            window_start_ms: latest.timestamp_ms.div_euclid(WINDOW_SIZE_MS) * WINDOW_SIZE_MS,
            window_end_ms: (latest.timestamp_ms.div_euclid(WINDOW_SIZE_MS) + 1) * WINDOW_SIZE_MS,
            price: latest.price,
        }
    }

    fn merge(
        &self,
        mut left: WindowPriceAccumulator,
        right: WindowPriceAccumulator,
    ) -> WindowPriceAccumulator {
        if let Some(right_latest) = right.latest {
            let replace = left.latest.as_ref().is_none_or(|left_latest| {
                (
                    right_latest.timestamp_ms,
                    right_latest.submillisecond_tick,
                    right_latest.sequence,
                ) > (
                    left_latest.timestamp_ms,
                    left_latest.submillisecond_tick,
                    left_latest.sequence,
                )
            });
            if replace {
                left.latest = Some(right_latest);
            }
        }
        left
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AdviceKind {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Advice {
    pub(crate) kind: AdviceKind,
    pub(crate) timestamp_ms: i64,
}

pub(crate) struct DebsOutput {
    pub(crate) symbol: String,
    pub(crate) window_start_ms: i64,
    pub(crate) window_end_ms: i64,
    pub(crate) closing_price: f64,
    pub(crate) ema_38: f64,
    pub(crate) ema_100: f64,
    pub(crate) latest_advice: Option<Advice>,
    pub(crate) recent_advices: Vec<Advice>,
}

#[derive(Default)]
pub(crate) struct EmaProcessor {
    symbols: HashMap<String, SymbolState>,
}

#[derive(Default)]
struct SymbolState {
    ema_38: f64,
    ema_100: f64,
    advices: VecDeque<Advice>,
}

impl EmaProcessor {
    pub(crate) fn process(&mut self, price: &WindowPrice) -> DebsOutput {
        const ALPHA_38: f64 = 2.0 / 39.0;
        const ALPHA_100: f64 = 2.0 / 101.0;

        let state = self.symbols.entry(price.symbol.clone()).or_default();
        let previous_ema_38 = state.ema_38;
        let previous_ema_100 = state.ema_100;
        let ema_38 = price.price * ALPHA_38 + previous_ema_38 * (1.0 - ALPHA_38);
        let ema_100 = price.price * ALPHA_100 + previous_ema_100 * (1.0 - ALPHA_100);
        let advice = if ema_38 > ema_100 && previous_ema_38 <= previous_ema_100 {
            Some(Advice {
                kind: AdviceKind::Buy,
                timestamp_ms: price.window_end_ms,
            })
        } else if ema_38 < ema_100 && previous_ema_38 >= previous_ema_100 {
            Some(Advice {
                kind: AdviceKind::Sell,
                timestamp_ms: price.window_end_ms,
            })
        } else {
            None
        };

        state.ema_38 = ema_38;
        state.ema_100 = ema_100;
        if let Some(advice) = advice {
            state.advices.push_back(advice);
            if state.advices.len() > 3 {
                state.advices.pop_front();
            }
        }

        DebsOutput {
            symbol: price.symbol.clone(),
            window_start_ms: price.window_start_ms,
            window_end_ms: price.window_end_ms,
            closing_price: price.price,
            ema_38,
            ema_100,
            latest_advice: advice,
            recent_advices: state.advices.iter().copied().collect(),
        }
    }
}

impl RichFlatMapFunction<WindowPrice, DebsOutput> for EmaProcessor {
    fn flat_map(&mut self, price: &WindowPrice) -> Result<Vec<DebsOutput>, String> {
        Ok(vec![self.process(price)])
    }
}

#[cfg(test)]
mod tests {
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
}
