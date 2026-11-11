// SPDX-License-Identifier: MIT OR Apache-2.0
//! Executes the DSPBench local Markov fraud-detection pipeline.

use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use flink_rs_streaming::{ExecutionEnvironment, RichFlatMapFunction};

use crate::MarkovModel;

const DEFAULT_MODEL: &str = include_str!("data/markov-model.txt");

/// Configuration for the DSPBench fraud-detection workload.
#[derive(Clone, Debug)]
pub struct FraudConfig {
    /// Optional DSPBench `card,transaction,state` CSV file.
    pub input_path: Option<PathBuf>,
    /// Number of generated records when no input file is supplied.
    pub event_count: usize,
    /// Maximum CSV rows to consume when `input_path` is set.
    pub max_records: Option<usize>,
    /// Number of per-card states used to score one sequence.
    pub sequence_window_size: usize,
    /// Emit an alert when the miss-probability score is greater than this value.
    pub threshold: f64,
}

impl Default for FraudConfig {
    fn default() -> Self {
        Self {
            input_path: None,
            event_count: 20_000,
            max_records: None,
            sequence_window_size: 5,
            threshold: 0.96,
        }
    }
}

impl FraudConfig {
    /// Validates the model window and score threshold.
    pub fn validate(&self) -> Result<(), String> {
        if self.sequence_window_size < 2 {
            return Err("sequence window size must be at least 2".to_owned());
        }
        if !self.threshold.is_finite() || !(0.0..=1.0).contains(&self.threshold) {
            return Err("threshold must be finite and between 0 and 1".to_owned());
        }
        Ok(())
    }
}

/// An outlier emitted by the Markov sequence predictor.
#[derive(Clone, Debug, PartialEq)]
pub struct FraudAlert {
    /// Card or entity identifier.
    pub entity_id: String,
    /// Average miss probability for the state transitions.
    pub score: f64,
    /// State tokens in the scored sequence.
    pub states: Vec<String>,
}

/// Counters and timing from one local fraud-detection run.
#[derive(Clone, Debug)]
pub struct FraudRunReport {
    /// Number of input transactions consumed.
    pub input_events: usize,
    /// Number of complete state sequences scored.
    pub evaluated_sequences: u64,
    /// Number of emitted fraud alerts.
    pub alert_count: usize,
    /// Wall-clock time including file loading and execution.
    pub elapsed: Duration,
    /// Stable checksum of alert entity, score, and state output.
    pub checksum: u64,
}

/// Runs the DSPBench Markov-model fraud-detection pipeline.
pub fn run_fraud_detection(config: &FraudConfig) -> Result<FraudRunReport, Box<dyn Error>> {
    config.validate().map_err(invalid_input)?;
    let started = Instant::now();
    let model = Arc::new(MarkovModel::parse(DEFAULT_MODEL).map_err(invalid_input)?);
    let transactions = if let Some(path) = config.input_path.as_ref() {
        read_transactions(path, config.max_records)?
    } else {
        generate_transactions(config.event_count, &model).map_err(invalid_input)?
    };

    let evaluated_sequences = Arc::new(AtomicU64::new(0));
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(transactions.iter().cloned())
        .key_by(|transaction| transaction.entity_id.clone())
        .flat_map_rich::<FraudAlert, _, _>({
            let model = Arc::clone(&model);
            let evaluated_sequences = Arc::clone(&evaluated_sequences);
            let sequence_window_size = config.sequence_window_size;
            let threshold = config.threshold;
            move || FraudPredictor {
                model: Arc::clone(&model),
                histories: HashMap::new(),
                sequence_window_size,
                threshold,
                evaluated_sequences: Arc::clone(&evaluated_sequences),
            }
        })
        .collect_records();

    environment
        .execute()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let alerts = result
        .values()
        .map_err(|error| io::Error::other(error.to_string()))?
        .into_iter()
        .map(|record| record.into_value())
        .collect::<Vec<_>>();

    Ok(FraudRunReport {
        input_events: transactions.len(),
        evaluated_sequences: evaluated_sequences.load(Ordering::Relaxed),
        alert_count: alerts.len(),
        elapsed: started.elapsed(),
        checksum: checksum_alerts(&alerts),
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Transaction {
    entity_id: String,
    state: String,
}

impl Transaction {
    fn parse(line: &str, line_number: usize) -> Result<Self, String> {
        let mut fields = line.trim_end_matches(['\r', '\n']).split(',');
        let entity_id = fields.next().unwrap_or_default().trim();
        let transaction_id = fields.next().unwrap_or_default().trim();
        let state = fields.next().unwrap_or_default().trim();
        if entity_id.is_empty() || transaction_id.is_empty() || state.is_empty() {
            return Err(format!(
                "line {line_number}: expected three non-empty CSV fields"
            ));
        }
        if fields.next().is_some() {
            return Err(format!(
                "line {line_number}: expected exactly three CSV fields"
            ));
        }
        Ok(Self {
            entity_id: entity_id.to_owned(),
            state: state.to_owned(),
        })
    }
}

struct FraudPredictor {
    model: Arc<MarkovModel>,
    histories: HashMap<String, VecDeque<(usize, String)>>,
    sequence_window_size: usize,
    threshold: f64,
    evaluated_sequences: Arc<AtomicU64>,
}

impl RichFlatMapFunction<Transaction, FraudAlert> for FraudPredictor {
    fn flat_map(&mut self, transaction: &Transaction) -> Result<Vec<FraudAlert>, String> {
        let state_index = self
            .model
            .state_index(&transaction.state)
            .ok_or_else(|| format!("unknown state {:?}", transaction.state))?;
        let history = self
            .histories
            .entry(transaction.entity_id.clone())
            .or_default();
        history.push_back((state_index, transaction.state.clone()));
        if history.len() > self.sequence_window_size {
            history.pop_front();
        }
        if history.len() < self.sequence_window_size {
            return Ok(Vec::new());
        }

        let sequence = history.iter().map(|(index, _)| *index).collect::<Vec<_>>();
        let score = self.model.miss_probability(&sequence)?;
        self.evaluated_sequences.fetch_add(1, Ordering::Relaxed);
        if score <= self.threshold {
            return Ok(Vec::new());
        }

        Ok(vec![FraudAlert {
            entity_id: transaction.entity_id.clone(),
            score,
            states: history.iter().map(|(_, state)| state.clone()).collect(),
        }])
    }
}

fn read_transactions(
    path: &PathBuf,
    max_records: Option<usize>,
) -> Result<Vec<Transaction>, Box<dyn Error>> {
    let file = File::open(path)?;
    let mut transactions = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        if max_records.is_some_and(|limit| transactions.len() >= limit) {
            break;
        }
        let line = line?;
        transactions.push(Transaction::parse(&line, index + 1).map_err(invalid_input)?);
    }
    Ok(transactions)
}

fn generate_transactions(count: usize, model: &MarkovModel) -> Result<Vec<Transaction>, String> {
    let normal = model.state_index("MNN").unwrap_or(0);
    let unusual = model
        .state_index("HHS")
        .unwrap_or_else(|| model.states().len().saturating_sub(1));
    let normal = model
        .states()
        .get(normal)
        .ok_or_else(|| "Markov model has no states".to_owned())?;
    let unusual = model
        .states()
        .get(unusual)
        .ok_or_else(|| "Markov model has no states".to_owned())?;

    Ok((0..count)
        .map(|index| {
            let card_index = index % 64;
            let per_card_index = index / 64;
            let state = if per_card_index % 64 < 32 {
                normal
            } else {
                unusual
            };
            Transaction {
                entity_id: format!("card-{card_index:04}"),
                state: state.clone(),
            }
        })
        .collect())
}

fn checksum_alerts(alerts: &[FraudAlert]) -> u64 {
    let mut checksum = 0xcbf29ce484222325u64;
    for alert in alerts {
        for byte in alert
            .entity_id
            .bytes()
            .chain(alert.score.to_bits().to_le_bytes())
            .chain(alert.states.iter().flat_map(|state| state.bytes()))
        {
            checksum ^= u64::from(byte);
            checksum = checksum.wrapping_mul(0x100000001b3);
        }
    }
    checksum
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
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
}
