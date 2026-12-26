// SPDX-License-Identifier: MIT OR Apache-2.0
//! DEBS 2014 Smart Homes queries on the local flink-rs executor.

pub mod errors;

mod runner;

pub use runner::{DebsConfig, DebsResult, DebsRunReport, Measurement, PlugKey, run_debs2014};
