// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::model::NexmarkOutput;
use crate::{NexmarkConfig, NexmarkQuery};

use super::{collect_query, run_query};

fn test_config() -> NexmarkConfig {
    NexmarkConfig {
        event_count: 1_200,
        ..NexmarkConfig::default()
    }
}

#[test]
fn all_numbered_queries_run_and_return_their_query_results() {
    for query in NexmarkQuery::ALL {
        let output = collect_query(query, &test_config()).unwrap();

        assert!(!output.is_empty(), "{query} returned no results");
        assert!(
            output
                .iter()
                .all(|record| record.query_number() == query.number()),
            "{query} returned a result for another query"
        );

        match query {
            NexmarkQuery::Q0 => assert_eq!(output.len(), 1_200),
            NexmarkQuery::Q1 => assert_eq!(output.len(), 944),
            NexmarkQuery::Q2 => assert_eq!(output.len(), 4),
            NexmarkQuery::Q3 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query3LocalSuggestion {
                    seller_state,
                    ..
                } if matches!(seller_state.as_str(), "CA" | "OR" | "ID")
            ))),
            NexmarkQuery::Q4 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query4AveragePriceByCategory {
                    winning_bid_count,
                    total_price_cents,
                    ..
                } if *winning_bid_count > 0 && *total_price_cents > 0
            ))),
            NexmarkQuery::Q5 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query5HotItem { bid_count, .. } if *bid_count > 0
            ))),
            NexmarkQuery::Q6 => {
                assert_eq!(output.len(), 236);
                assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query6AverageSellingPriceBySeller {
                        auction_count,
                        total_price_cents,
                        ..
                    } if (1..=10).contains(auction_count) && *total_price_cents > 0
                )));
            }
            NexmarkQuery::Q7 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query7HighestBid { price_cents, .. } if *price_cents > 0
            ))),
            NexmarkQuery::Q8 => assert_eq!(output.len(), 20),
            NexmarkQuery::Q9 => {
                assert_eq!(output.len(), 236);
                assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query9WinningBid {
                        auction_id,
                        price_cents,
                        ..
                    } if *price_cents == 10_000 + ((auction_id - 1) % 1_000) * 10 + 150
                )));
            }
            NexmarkQuery::Q10 => assert_eq!(output.len(), 1_200),
            NexmarkQuery::Q11 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query11UserSession { bid_count, .. } if *bid_count > 0
            ))),
            NexmarkQuery::Q12 => assert!(output.iter().all(|record| matches!(
                record,
                NexmarkOutput::Query12ProcessingTimeWindow { bid_count, .. } if *bid_count > 0
            ))),
        }
    }
}

#[test]
fn q10_writes_one_log_line_for_each_input_event() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("flink-rs-nexmark-{unique}"));
    let config = NexmarkConfig {
        event_count: 60,
        output_dir: output_dir.clone(),
        ..NexmarkConfig::default()
    };

    let report = run_query(NexmarkQuery::Q10, &config).unwrap();
    let log_path = report.log_path.unwrap();
    let lines = fs::read_to_string(&log_path).unwrap();

    assert_eq!(report.output_records, 60);
    assert_eq!(lines.lines().count(), 60);
    fs::remove_dir_all(output_dir).unwrap();
}

#[test]
fn rejects_invalid_sliding_and_processing_time_windows() {
    let config = NexmarkConfig {
        sliding_period_ms: 20_000,
        ..NexmarkConfig::default()
    };
    assert!(config.validate().is_err());

    let config = NexmarkConfig {
        processing_time_window_ms: 0,
        ..NexmarkConfig::default()
    };
    assert!(config.validate().is_err());
}
