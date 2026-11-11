// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate error formatting, sources, and graph validation conversions from execution flow.

use super::*;

impl fmt::Display for ExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidGraph(error) => write!(formatter, "invalid stream graph: {error}"),
            Self::ExecutionAlreadyRunning => {
                write!(
                    formatter,
                    "this execution environment is already running a job"
                )
            }
            Self::ExecutionLockPoisoned => {
                write!(formatter, "the execution environment lock is poisoned")
            }
            Self::OperatorFailed {
                node_id,
                operator,
                stage,
                record_index,
                message,
            } => {
                write!(formatter, "{operator} node {node_id} failed during {stage}")?;
                if let Some(record_index) = record_index {
                    write!(formatter, " for record {record_index}")?;
                }
                write!(formatter, ": {message}")
            }
            Self::MultipleFailures {
                primary,
                additional,
            } => {
                write!(formatter, "{primary}")?;
                if additional.is_empty() {
                    return Ok(());
                }
                write!(formatter, "; additional failures: ")?;
                for (index, error) in additional.iter().enumerate() {
                    if index > 0 {
                        write!(formatter, "; ")?;
                    }
                    write!(formatter, "{error}")?;
                }
                Ok(())
            }
            Self::MissingInput { node_id, input_id } => write!(
                formatter,
                "node {node_id} is missing output from upstream node {input_id}"
            ),
            Self::RecordCountOverflow { node_id } => {
                write!(formatter, "input record count overflowed at node {node_id}")
            }
            Self::WatermarkValveFailed { node_id, message } => {
                write!(
                    formatter,
                    "watermark valve at node {node_id} failed: {message}"
                )
            }
            Self::UnsupportedPollingGraph { reason } => {
                write!(
                    formatter,
                    "source graph is unsupported by this executor: {reason}"
                )
            }
        }
    }
}

impl std::error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidGraph(error) => Some(error),
            Self::MultipleFailures { primary, .. } => Some(primary.as_ref()),
            Self::ExecutionAlreadyRunning
            | Self::ExecutionLockPoisoned
            | Self::OperatorFailed { .. }
            | Self::MissingInput { .. }
            | Self::RecordCountOverflow { .. }
            | Self::WatermarkValveFailed { .. }
            | Self::UnsupportedPollingGraph { .. } => None,
        }
    }
}

impl From<GraphValidationError> for ExecutionError {
    fn from(error: GraphValidationError) -> Self {
        Self::InvalidGraph(error)
    }
}
