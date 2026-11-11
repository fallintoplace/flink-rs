// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{
    FraudConfig, MarkovModel, Transaction, generate_transactions, run_fraud_detection,
};

const MODEL: &str = "A,B\n0.99,0.01\n0.01,0.99\n";

#[test]
fn parses_dspbench_transaction_fields_and_rejects_malformed_rows() {
    assert_eq!(
        Transaction::parse("card-1,txn-1,A", 1).unwrap(),
        Transaction {
            entity_id: "card-1".to_owned(),
            state: "A".to_owned(),
        }
    );
    assert!(Transaction::parse("card-1,txn-1", 2).is_err());
    assert!(Transaction::parse("card-1,txn-1,A,extra", 3).is_err());
}

#[test]
fn validates_window_and_threshold_edges() {
    assert!(
        FraudConfig {
            sequence_window_size: 1,
            ..FraudConfig::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        FraudConfig {
            threshold: f64::NAN,
            ..FraudConfig::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        FraudConfig {
            threshold: 1.01,
            ..FraudConfig::default()
        }
        .validate()
        .is_err()
    );
}

#[test]
fn generated_records_use_model_states_and_have_stable_keys() {
    let model = MarkovModel::parse(MODEL).unwrap();
    let records = generate_transactions(64 * 33, &model).unwrap();
    assert_eq!(records.len(), 64 * 33);
    assert_eq!(records[0].entity_id, records[64].entity_id);
    assert_eq!(records[0].state, "A");
    assert_eq!(records[64 * 32].state, "B");
}

#[test]
fn local_pipeline_scores_and_emits_markov_outliers() {
    let report = run_fraud_detection(&FraudConfig {
        event_count: 4_096,
        ..FraudConfig::default()
    })
    .unwrap();

    assert_eq!(report.input_events, 4_096);
    assert!(report.evaluated_sequences > 0);
    assert!(report.alert_count > 0);
    assert_ne!(report.checksum, 0);
}
