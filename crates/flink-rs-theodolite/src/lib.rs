// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local versions of the four Theodolite stream-processing workload shapes.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod errors;

mod generator;
mod model;
mod runner;

pub use runner::{
    TheodoliteConfig, TheodoliteRunError, TheodoliteRunReport, TheodoliteWorkload, run_theodolite,
};
