// SPDX-License-Identifier: MIT OR Apache-2.0
//! Linear Road result records and validator-compatible CSV rows.

/// Output file class used by the Linear Road validator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputKind {
    /// Toll notifications, written as type 0 rows.
    TollAlerts,
    /// Accident notifications, written as type 1 rows.
    AccidentAlerts,
    /// Account balance responses, written as type 2 rows.
    AccountBalances,
    /// Daily expenditure responses, written as type 3 rows.
    DailyExpenditures,
    /// Travel time estimates, written as type 4 rows.
    TravelTimeEstimates,
}

impl OutputKind {
    /// Returns the default file name for this output class.
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::TollAlerts => "toll-alerts.csv",
            Self::AccidentAlerts => "accident-alerts.csv",
            Self::AccountBalances => "account-balances.csv",
            Self::DailyExpenditures => "daily-expenditures.csv",
            Self::TravelTimeEstimates => "travel-time-estimates.csv",
        }
    }
}

/// One result row produced by the Linear Road benchmark workload.
#[derive(Clone, Debug, PartialEq)]
pub enum OutputRecord {
    /// Toll quoted to a vehicle on entering a segment.
    TollAlert {
        /// Vehicle identifier.
        vehicle_id: i64,
        /// Input time that triggered the notification.
        time: i64,
        /// System emission time in seconds from the run start.
        emit: i64,
        /// Five-minute latest average velocity.
        lav: i64,
        /// Toll amount for the segment.
        toll: i64,
    },
    /// Accident notification sent to an approaching vehicle.
    AccidentAlert {
        /// Input time that triggered the notification.
        time: i64,
        /// System emission time in seconds from the run start.
        emit: i64,
        /// Vehicle identifier receiving the alert.
        vehicle_id: i64,
        /// Segment containing the accident.
        segment: i64,
    },
    /// Current account balance response.
    AccountBalance {
        /// Request time.
        time: i64,
        /// System emission time in seconds from the run start.
        emit: i64,
        /// Request identifier.
        query_id: i64,
        /// Time at which the returned balance was accurate.
        result_time: i64,
        /// Account balance in toll units.
        balance: i64,
    },
    /// Historical daily expenditure response.
    DailyExpenditure {
        /// Request time.
        time: i64,
        /// System emission time in seconds from the run start.
        emit: i64,
        /// Request identifier.
        query_id: i64,
        /// Total tolls for the requested day and expressway.
        balance: i64,
    },
    /// Historical travel time and toll estimate.
    TravelTimeEstimate {
        /// Request identifier.
        query_id: i64,
        /// Estimated travel time in seconds.
        travel_time_seconds: f64,
        /// Estimated toll in toll units.
        toll: i64,
    },
}

impl OutputRecord {
    pub(crate) fn set_emit_time(&mut self, emit_time: i64) {
        match self {
            Self::TollAlert { emit, .. }
            | Self::AccidentAlert { emit, .. }
            | Self::AccountBalance { emit, .. }
            | Self::DailyExpenditure { emit, .. } => *emit = emit_time,
            Self::TravelTimeEstimate { .. } => {}
        }
    }

    /// Returns the file class for this record.
    pub const fn kind(&self) -> OutputKind {
        match self {
            Self::TollAlert { .. } => OutputKind::TollAlerts,
            Self::AccidentAlert { .. } => OutputKind::AccidentAlerts,
            Self::AccountBalance { .. } => OutputKind::AccountBalances,
            Self::DailyExpenditure { .. } => OutputKind::DailyExpenditures,
            Self::TravelTimeEstimate { .. } => OutputKind::TravelTimeEstimates,
        }
    }

    /// Formats this record as a headerless row accepted by the official
    /// validator's `COPY` input tables.
    pub fn to_csv_row(&self) -> String {
        match self {
            Self::TollAlert {
                vehicle_id,
                time,
                emit,
                lav,
                toll,
            } => format!("0,{vehicle_id},{time},{emit},{lav},{toll}"),
            Self::AccidentAlert {
                time,
                emit,
                vehicle_id,
                segment,
            } => format!("1,{time},{emit},{vehicle_id},{segment}"),
            Self::AccountBalance {
                time,
                emit,
                query_id,
                result_time,
                balance,
            } => format!("2,{time},{emit},{query_id},{result_time},{balance}"),
            Self::DailyExpenditure {
                time,
                emit,
                query_id,
                balance,
            } => format!("3,{time},{emit},{query_id},{balance}"),
            Self::TravelTimeEstimate {
                query_id,
                travel_time_seconds,
                toll,
            } => format!("4,{query_id},{travel_time_seconds},{toll}"),
        }
    }
}

#[cfg(test)]
mod tests {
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
}
