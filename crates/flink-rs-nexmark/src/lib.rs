// SPDX-License-Identifier: MIT OR Apache-2.0
//! Deterministic local Nexmark query runner for `flink-rs`.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod errors;

mod generator;
mod model;
mod queries;
mod runner;

pub use model::{Auction, Bid, EventKind, NexmarkEvent, NexmarkOutput, Person};
pub use queries::NexmarkQuery;
pub use runner::{NexmarkConfig, NexmarkRunError, NexmarkRunReport, run_query};
