// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{OutputKind, OutputRecord};

#[test]
fn formats_validator_output_rows_in_expected_column_order() {
    let examples = [
        (
            OutputRecord::TollAlert {
                vehicle_id: 17,
                time: 60,
                emit: 61,
                lav: 38,
                toll: 72,
            },
            OutputKind::TollAlerts,
            "0,17,60,61,38,72",
        ),
        (
            OutputRecord::AccidentAlert {
                time: 90,
                emit: 91,
                vehicle_id: 17,
                segment: 4,
            },
            OutputKind::AccidentAlerts,
            "1,90,91,17,4",
        ),
        (
            OutputRecord::AccountBalance {
                time: 120,
                emit: 121,
                query_id: 7,
                result_time: 90,
                balance: 72,
            },
            OutputKind::AccountBalances,
            "2,120,121,7,90,72",
        ),
        (
            OutputRecord::DailyExpenditure {
                time: 180,
                emit: 181,
                query_id: 8,
                balance: 99,
            },
            OutputKind::DailyExpenditures,
            "3,180,181,8,99",
        ),
        (
            OutputRecord::TravelTimeEstimate {
                query_id: 9,
                travel_time_seconds: 125.5,
                toll: 10,
            },
            OutputKind::TravelTimeEstimates,
            "4,9,125.5,10",
        ),
    ];

    for (record, expected_kind, expected_row) in examples {
        assert_eq!(record.kind(), expected_kind);
        assert_eq!(record.to_csv_row(), expected_row);
    }
}

#[test]
fn uses_distinct_default_file_names_for_output_classes() {
    let names = [
        OutputKind::TollAlerts.file_name(),
        OutputKind::AccidentAlerts.file_name(),
        OutputKind::AccountBalances.file_name(),
        OutputKind::DailyExpenditures.file_name(),
        OutputKind::TravelTimeEstimates.file_name(),
    ];
    let mut unique = names.to_vec();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), names.len());
}
