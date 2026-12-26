// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local offline runner for the DEBS 2022 market-data challenge workload.

pub mod errors;

mod model;
mod runner;
mod source;

pub use runner::{DebsConfig, DebsRunError, DebsRunReport, run_debs2022};
