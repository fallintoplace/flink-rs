// SPDX-License-Identifier: MIT OR Apache-2.0
//! Yahoo Streaming Benchmark workload for `flink-rs`.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod errors;

mod generator;
mod model;
mod pipeline;
mod runner;

pub use runner::{YsbConfig, YsbRunError, YsbRunReport, run_ysb};
