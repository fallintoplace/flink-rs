// SPDX-License-Identifier: MIT OR Apache-2.0
//! DSPBench fraud-detection workload for the local flink-rs executor.

pub mod errors;

mod model;
mod runner;

pub use model::MarkovModel;
pub use runner::{FraudAlert, FraudConfig, FraudRunReport, run_fraud_detection};
