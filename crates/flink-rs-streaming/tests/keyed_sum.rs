// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord, SumValue,
};

#[derive(Clone, Debug, Eq, PartialEq)]
struct Sale {
    market: char,
    id: u8,
    amount: i32,
}

#[test]
fn scalar_keyed_sum_emits_each_running_total_with_the_input_timestamp() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(10, 20),
            StreamRecord::with_timestamp(2, 11),
            StreamRecord::with_timestamp(4, 12),
            StreamRecord::with_timestamp(5, 21),
        ])
        .key_by(|value| value % 2)
        .sum()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(10, 20),
            StreamRecord::with_timestamp(12, 11),
            StreamRecord::with_timestamp(16, 12),
            StreamRecord::with_timestamp(6, 21),
        ]
    );
}

#[test]
fn keyed_sum_by_preserves_other_fields_from_the_first_record_for_each_key() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 1,
                    amount: 3,
                },
                10,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'b',
                    id: 2,
                    amount: 10,
                },
                20,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 3,
                    amount: 4,
                },
                30,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'b',
                    id: 4,
                    amount: -2,
                },
                40,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 5,
                    amount: 2,
                },
                50,
            ),
        ])
        .key_by(|sale| sale.market)
        .sum_by(
            |sale| sale.amount,
            |sale, total| Sale {
                amount: total,
                ..sale.clone()
            },
        )
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 1,
                    amount: 3,
                },
                10,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'b',
                    id: 2,
                    amount: 10,
                },
                20,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 1,
                    amount: 7,
                },
                30,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'b',
                    id: 2,
                    amount: 8,
                },
                40,
            ),
            StreamRecord::with_timestamp(
                Sale {
                    market: 'a',
                    id: 1,
                    amount: 9,
                },
                50,
            ),
        ]
    );
}

#[test]
fn keyed_sum_wraps_integers_and_adds_floating_point_values() {
    let integers = ExecutionEnvironment::new();
    let integer_result = integers
        .from_collection([i32::MAX, 1])
        .key_by(|_| ())
        .sum()
        .collect();

    integers.execute().unwrap();

    assert_eq!(integer_result.values().unwrap(), vec![i32::MAX, i32::MIN]);

    let floats = ExecutionEnvironment::new();
    let float_result = floats
        .from_collection([1.25_f64, 2.5])
        .key_by(|_| ())
        .sum()
        .collect();

    floats.execute().unwrap();

    assert_eq!(float_result.values().unwrap(), vec![1.25, 3.75]);
}

#[test]
fn custom_sum_values_can_be_used_for_scalar_keyed_sum() {
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    struct Points(i64);

    impl SumValue for Points {
        fn add(self, other: Self) -> Self {
            Self(self.0 + other.0)
        }
    }

    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([Points(4), Points(7), Points(5)])
        .key_by(|_| ())
        .sum()
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![Points(4), Points(11), Points(16)]
    );
}

#[test]
fn fallible_keyed_sum_reports_selector_errors_at_the_input_record() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([
            Sale {
                market: 'a',
                id: 1,
                amount: 1,
            },
            Sale {
                market: 'a',
                id: 2,
                amount: 2,
            },
        ])
        .key_by(|sale| sale.market)
        .try_sum_by(
            |sale| {
                if sale.amount == 2 {
                    Err("cannot read this amount")
                } else {
                    Ok(sale.amount)
                }
            },
            |sale, total| {
                Ok::<_, &'static str>(Sale {
                    amount: total,
                    ..sale.clone()
                })
            },
        );
    let node_id = result.node_id();
    result.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message == "cannot read this amount"
    ));
}

#[test]
fn fallible_keyed_sum_reports_update_errors_at_the_input_record() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([
            Sale {
                market: 'a',
                id: 1,
                amount: 1,
            },
            Sale {
                market: 'a',
                id: 2,
                amount: 2,
            },
        ])
        .key_by(|sale| sale.market)
        .try_sum_by(
            |sale| Ok::<_, &'static str>(sale.amount),
            |sale, total| {
                if total > 2 {
                    Err("running total is too large")
                } else {
                    Ok(Sale {
                        amount: total,
                        ..sale.clone()
                    })
                }
            },
        );
    let node_id = result.node_id();
    result.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message == "running total is too large"
    ));
}
