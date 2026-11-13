// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local execution errors and lifecycle failure stages.

use super::*;

/// The lifecycle stage in which a local operator failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperatorStage {
    /// The operator's open callback failed.
    Open,
    /// The operator failed while processing a source or record.
    Process,
    /// The operator's close callback failed.
    Close,
}

impl fmt::Display for OperatorStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open => write!(formatter, "open"),
            Self::Process => write!(formatter, "process"),
            Self::Close => write!(formatter, "close"),
        }
    }
}

/// An error encountered while validating or executing a stream graph.
#[derive(Debug)]
pub enum ExecutionError {
    /// The environment's graph could not be translated into a valid plan.
    InvalidGraph(GraphValidationError),
    /// Another execution using this environment is already running.
    ExecutionAlreadyRunning,
    /// The environment's execution guard was poisoned by a panic.
    ExecutionLockPoisoned,
    /// An operator returned an error or panicked during execution.
    OperatorFailed {
        /// The failed operator's graph node.
        node_id: StreamNodeId,
        /// The operator's display name.
        operator: String,
        /// The lifecycle stage in which the failure occurred.
        stage: OperatorStage,
        /// The zero-based record index, if the failure occurred for a record.
        record_index: Option<usize>,
        /// The operator error or panic message.
        message: String,
    },
    /// Multiple failures encountered during execution or sink cleanup.
    MultipleFailures {
        /// The execution failure, or first cleanup failure if execution succeeded.
        primary: Box<ExecutionError>,
        /// Other execution or cleanup failures encountered after the primary failure.
        additional: Vec<ExecutionError>,
    },
    /// A validated operator's upstream output was missing during execution.
    MissingInput {
        /// The node whose input could not be found.
        node_id: StreamNodeId,
        /// The missing upstream node.
        input_id: StreamNodeId,
    },
    /// The number of records entering an operator exceeds `usize`.
    RecordCountOverflow {
        /// The node whose input count overflowed.
        node_id: StreamNodeId,
    },
    /// A multi-input watermark valve rejected an input event.
    WatermarkValveFailed {
        /// The multi-input node whose event was rejected.
        node_id: StreamNodeId,
        /// The valve error.
        message: String,
    },
    /// A source graph uses a shape unsupported by the incremental executor.
    UnsupportedPollingGraph {
        /// The reason incremental execution cannot run this graph.
        reason: &'static str,
    },
}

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
