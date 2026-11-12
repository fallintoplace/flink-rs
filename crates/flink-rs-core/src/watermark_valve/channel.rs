// SPDX-License-Identifier: MIT OR Apache-2.0
//! Watermark valve input-channel and subpartition state.

use super::*;

#[derive(Clone, Debug)]
pub(super) enum InputChannel {
    Single {
        subpartition_index: usize,
        status_index: usize,
    },
    Shared {
        status_indexes: HashMap<usize, usize>,
    },
}

impl InputChannel {
    pub(super) fn subpartition_count(&self) -> usize {
        match self {
            Self::Single { .. } => 1,
            Self::Shared { status_indexes } => status_indexes.len(),
        }
    }

    pub(super) fn single_status_index(&self) -> Option<usize> {
        match self {
            Self::Single { status_index, .. } => Some(*status_index),
            Self::Shared { .. } => None,
        }
    }

    pub(super) fn status_index(&self, subpartition_index: usize) -> Option<usize> {
        match self {
            Self::Single {
                subpartition_index: configured_index,
                status_index,
            } => (*configured_index == subpartition_index).then_some(*status_index),
            Self::Shared { status_indexes } => status_indexes.get(&subpartition_index).copied(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SubpartitionStatus {
    pub(super) watermark: Watermark,
    pub(super) status: WatermarkStatus,
    pub(super) heap_index: Option<usize>,
}

impl SubpartitionStatus {
    pub(super) const fn new(index: usize) -> Self {
        Self {
            watermark: Watermark::MIN,
            status: WatermarkStatus::Active,
            heap_index: Some(index),
        }
    }
}
