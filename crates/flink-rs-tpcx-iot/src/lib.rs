// SPDX-License-Identifier: MIT OR Apache-2.0
//! A local TPCx-IoT-style workload that runs through the flink-rs DataStream API.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod errors;

mod database;
mod generator;
mod model;
mod runner;

pub use runner::{DatabaseRunMetrics, TpcxIotConfig, TpcxIotError, TpcxIotReport, run_tpcx_iot};
