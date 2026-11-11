// SPDX-License-Identifier: MIT OR Apache-2.0
//! Combines watermarks from multiple active inputs.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::error::Error;
use std::fmt;

use crate::{Watermark, WatermarkStatus};

/// Receives watermark and activity signals emitted by [`StatusWatermarkValve`].
pub trait WatermarkValveOutput {
    /// Emits a watermark that advances event-time progress.
    fn emit_watermark(&mut self, watermark: Watermark);

    /// Emits a change in whether downstream inputs should expect watermarks.
    fn emit_watermark_status(&mut self, status: WatermarkStatus);
}

/// Errors returned by [`StatusWatermarkValve`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatermarkValveError {
    /// An input channel index is outside the valve's configured channel range.
    InvalidChannelIndex {
        /// The requested zero-based channel index.
        index: usize,
        /// The number of channels configured for the valve.
        input_channels: usize,
    },
    /// A configured input channel has no subpartitions.
    EmptyInputChannel {
        /// The zero-based input channel index.
        channel_index: usize,
    },
    /// A subpartition index appears more than once in one input channel.
    DuplicateSubpartitionIndex {
        /// The zero-based input channel index.
        channel_index: usize,
        /// The duplicate subpartition index.
        subpartition_index: usize,
    },
    /// A watermark references a subpartition not configured for its input channel.
    InvalidSubpartitionIndex {
        /// The zero-based input channel index.
        channel_index: usize,
        /// The requested subpartition index.
        subpartition_index: usize,
    },
    /// A channel with multiple subpartitions needs an explicit subpartition index.
    SubpartitionIndexRequired {
        /// The zero-based input channel index.
        channel_index: usize,
        /// The number of subpartitions on the channel.
        subpartition_count: usize,
    },
    /// Watermark status events cannot be routed when an input channel is shared.
    WatermarkStatusUnsupportedForSharedInput,
}

impl fmt::Display for WatermarkValveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidChannelIndex {
                index,
                input_channels,
            } => write!(
                formatter,
                "input channel index {index} is outside 0..{input_channels}"
            ),
            Self::EmptyInputChannel { channel_index } => {
                write!(
                    formatter,
                    "input channel {channel_index} has no subpartitions"
                )
            }
            Self::DuplicateSubpartitionIndex {
                channel_index,
                subpartition_index,
            } => write!(
                formatter,
                "input channel {channel_index} contains duplicate subpartition {subpartition_index}"
            ),
            Self::InvalidSubpartitionIndex {
                channel_index,
                subpartition_index,
            } => write!(
                formatter,
                "subpartition {subpartition_index} is not configured for input channel {channel_index}"
            ),
            Self::SubpartitionIndexRequired {
                channel_index,
                subpartition_count,
            } => write!(
                formatter,
                "input channel {channel_index} has {subpartition_count} subpartitions; use input_subpartition_watermark"
            ),
            Self::WatermarkStatusUnsupportedForSharedInput => write!(
                formatter,
                "watermark status events are unsupported when an input channel has multiple subpartitions"
            ),
        }
    }
}

impl Error for WatermarkValveError {}

/// Tracks watermark progress for each subpartition on each input channel.
///
/// The valve emits the minimum watermark across aligned active subpartitions.
/// When an input channel has multiple subpartitions, watermarks must identify
/// their subpartition. Watermark-status events are unsupported for shared input
/// channels, matching Flink's network input behavior.
#[derive(Clone, Debug)]
pub struct StatusWatermarkValve {
    input_channels: Vec<InputChannel>,
    subpartitions: Vec<SubpartitionStatus>,
    has_shared_input_channel: bool,
    // Indexed min-heap: watermark updates and status changes stay O(log n) without per-event allocation.
    aligned_subpartitions: Vec<usize>,
    last_output_watermark: Watermark,
    last_output_status: WatermarkStatus,
}

impl StatusWatermarkValve {
    /// Creates a valve for `input_channels` channels.
    ///
    /// Every channel has one subpartition with index `0`, which starts active,
    /// aligned, and at [`Watermark::MIN`].
    pub fn new(input_channels: usize) -> Self {
        let mut channels = Vec::with_capacity(input_channels);
        let mut subpartitions = Vec::with_capacity(input_channels);
        for _ in 0..input_channels {
            let status_index = subpartitions.len();
            channels.push(InputChannel::Single {
                subpartition_index: 0,
                status_index,
            });
            subpartitions.push(SubpartitionStatus::new(status_index));
        }

        let aligned_subpartitions = (0..subpartitions.len()).collect();
        Self {
            input_channels: channels,
            subpartitions,
            has_shared_input_channel: false,
            aligned_subpartitions,
            last_output_watermark: Watermark::MIN,
            last_output_status: WatermarkStatus::Active,
        }
    }

    /// Creates a valve with the configured subpartition indexes for each input channel.
    ///
    /// Each outer vector entry describes one input channel. Its inner vector
    /// lists that channel's subpartition indexes. Every subpartition starts
    /// active, aligned, and at [`Watermark::MIN`]. Empty channels and duplicate
    /// indexes are rejected. When any input channel has multiple subpartitions,
    /// use [`Self::input_subpartition_watermark`] and do not send watermark
    /// status events.
    pub fn with_subpartitions(
        input_subpartitions: Vec<Vec<usize>>,
    ) -> Result<Self, WatermarkValveError> {
        let mut input_channels = Vec::with_capacity(input_subpartitions.len());
        let mut subpartitions = Vec::new();
        let mut has_shared_input_channel = false;

        for (channel_index, subpartition_indexes) in input_subpartitions.into_iter().enumerate() {
            if subpartition_indexes.is_empty() {
                return Err(WatermarkValveError::EmptyInputChannel { channel_index });
            }

            if subpartition_indexes.len() == 1 {
                let subpartition_index = subpartition_indexes[0];
                let status_index = subpartitions.len();
                subpartitions.push(SubpartitionStatus::new(status_index));
                input_channels.push(InputChannel::Single {
                    subpartition_index,
                    status_index,
                });
                continue;
            }

            has_shared_input_channel = true;
            let mut status_indexes = HashMap::with_capacity(subpartition_indexes.len());
            for subpartition_index in subpartition_indexes {
                let status_index = subpartitions.len();
                match status_indexes.entry(subpartition_index) {
                    Entry::Vacant(entry) => {
                        entry.insert(status_index);
                        subpartitions.push(SubpartitionStatus::new(status_index));
                    }
                    Entry::Occupied(_) => {
                        return Err(WatermarkValveError::DuplicateSubpartitionIndex {
                            channel_index,
                            subpartition_index,
                        });
                    }
                }
            }

            input_channels.push(InputChannel::Shared { status_indexes });
        }

        let aligned_subpartitions = (0..subpartitions.len()).collect();

        Ok(Self {
            input_channels,
            subpartitions,
            has_shared_input_channel,
            aligned_subpartitions,
            last_output_watermark: Watermark::MIN,
            last_output_status: WatermarkStatus::Active,
        })
    }

    /// Returns the number of input channels tracked by this valve.
    pub fn input_channel_count(&self) -> usize {
        self.input_channels.len()
    }

    /// Returns the total number of subpartitions tracked by this valve.
    pub fn input_subpartition_count(&self) -> usize {
        self.subpartitions.len()
    }

    /// Returns the last watermark emitted by the valve.
    pub const fn last_output_watermark(&self) -> Watermark {
        self.last_output_watermark
    }

    /// Returns the last activity status emitted by the valve.
    pub const fn last_output_status(&self) -> WatermarkStatus {
        self.last_output_status
    }

    /// Feeds a watermark from one input channel into the valve.
    ///
    /// Stale watermarks and watermarks from idle channels are ignored. Output
    /// callbacks are made only when the aggregate watermark advances. If the
    /// channel has multiple subpartitions, use
    /// [`Self::input_subpartition_watermark`] instead.
    pub fn input_watermark(
        &mut self,
        channel_index: usize,
        watermark: Watermark,
        output: &mut impl WatermarkValveOutput,
    ) -> Result<(), WatermarkValveError> {
        let channel = self.input_channel(channel_index)?;
        let Some(status_index) = channel.single_status_index() else {
            return Err(WatermarkValveError::SubpartitionIndexRequired {
                channel_index,
                subpartition_count: channel.subpartition_count(),
            });
        };

        self.input_subpartition_watermark_at(status_index, watermark, output);
        Ok(())
    }

    /// Feeds a watermark from one subpartition of an input channel into the valve.
    ///
    /// Use this method when an input channel carries multiple subpartitions.
    /// Stale watermarks and watermarks from idle subpartitions are ignored.
    /// Output callbacks are made only when the aggregate watermark advances.
    pub fn input_subpartition_watermark(
        &mut self,
        channel_index: usize,
        subpartition_index: usize,
        watermark: Watermark,
        output: &mut impl WatermarkValveOutput,
    ) -> Result<(), WatermarkValveError> {
        let status_index = self.subpartition_status_index(channel_index, subpartition_index)?;
        self.input_subpartition_watermark_at(status_index, watermark, output);
        Ok(())
    }

    fn input_subpartition_watermark_at(
        &mut self,
        status_index: usize,
        watermark: Watermark,
        output: &mut impl WatermarkValveOutput,
    ) {
        let (status, previous_watermark, was_aligned) = {
            let subpartition = &self.subpartitions[status_index];
            (
                subpartition.status,
                subpartition.watermark,
                subpartition.heap_index.is_some(),
            )
        };
        if self.last_output_status.is_idle() || status.is_idle() {
            return;
        }

        if watermark <= previous_watermark {
            return;
        }

        let caught_up = watermark >= self.last_output_watermark;
        self.subpartitions[status_index].watermark = watermark;
        if was_aligned {
            self.adjust_aligned_subpartition(status_index);
        } else if caught_up {
            self.insert_aligned_subpartition(status_index);
        }

        self.emit_new_min_watermark(output);
    }

    /// Feeds an active or idle signal from one input channel into the valve.
    ///
    /// This is supported only when every input channel carries exactly one
    /// subpartition. When every input channel becomes idle, the valve first
    /// emits the maximum watermark seen, then emits the idle status. Reactivation
    /// emits the active status before any resulting watermark.
    pub fn input_watermark_status(
        &mut self,
        channel_index: usize,
        status: WatermarkStatus,
        output: &mut impl WatermarkValveOutput,
    ) -> Result<(), WatermarkValveError> {
        if self.has_shared_input_channel {
            return Err(WatermarkValveError::WatermarkStatusUnsupportedForSharedInput);
        }

        let status_index = self.single_subpartition_status_index(channel_index)?;
        let current_status = self.subpartitions[status_index].status;
        if current_status == status {
            return Ok(());
        }

        match status {
            WatermarkStatus::Idle => self.mark_subpartition_idle(status_index, output),
            WatermarkStatus::Active => self.mark_subpartition_active(status_index, output),
        }

        Ok(())
    }

    fn mark_subpartition_idle(
        &mut self,
        status_index: usize,
        output: &mut impl WatermarkValveOutput,
    ) {
        let subpartition = &mut self.subpartitions[status_index];
        let was_aligned = subpartition.heap_index.is_some();
        subpartition.status = WatermarkStatus::Idle;

        if was_aligned {
            self.remove_aligned_subpartition(status_index);
        }

        if self
            .subpartitions
            .iter()
            .all(|subpartition| subpartition.status.is_idle())
        {
            self.emit_max_watermark(output);
            self.last_output_status = WatermarkStatus::Idle;
            output.emit_watermark_status(WatermarkStatus::Idle);
        } else {
            self.emit_new_min_watermark(output);
        }
    }

    fn mark_subpartition_active(
        &mut self,
        status_index: usize,
        output: &mut impl WatermarkValveOutput,
    ) {
        let watermark = self.subpartitions[status_index].watermark;
        let caught_up = watermark >= self.last_output_watermark;
        self.subpartitions[status_index].status = WatermarkStatus::Active;
        if caught_up {
            self.insert_aligned_subpartition(status_index);
        }

        if self.last_output_status.is_idle() {
            self.last_output_status = WatermarkStatus::Active;
            output.emit_watermark_status(WatermarkStatus::Active);
        }

        self.emit_new_min_watermark(output);
    }

    fn input_channel(&self, index: usize) -> Result<&InputChannel, WatermarkValveError> {
        self.input_channels
            .get(index)
            .ok_or(WatermarkValveError::InvalidChannelIndex {
                index,
                input_channels: self.input_channels.len(),
            })
    }

    fn subpartition_status_index(
        &self,
        channel_index: usize,
        subpartition_index: usize,
    ) -> Result<usize, WatermarkValveError> {
        self.input_channel(channel_index)?
            .status_index(subpartition_index)
            .ok_or(WatermarkValveError::InvalidSubpartitionIndex {
                channel_index,
                subpartition_index,
            })
    }

    fn single_subpartition_status_index(
        &self,
        channel_index: usize,
    ) -> Result<usize, WatermarkValveError> {
        let input_channel = self.input_channel(channel_index)?;
        Ok(input_channel
            .single_status_index()
            .expect("configured input channels have at least one subpartition"))
    }

    fn emit_new_min_watermark(&mut self, output: &mut impl WatermarkValveOutput) {
        let Some(&subpartition_index) = self.aligned_subpartitions.first() else {
            return;
        };
        let timestamp = self.subpartitions[subpartition_index].watermark.timestamp();

        if timestamp > self.last_output_watermark.timestamp() {
            self.last_output_watermark = Watermark::new(timestamp);
            output.emit_watermark(self.last_output_watermark);
        }
    }

    fn emit_max_watermark(&mut self, output: &mut impl WatermarkValveOutput) {
        let max_timestamp = self
            .subpartitions
            .iter()
            .map(|subpartition| subpartition.watermark.timestamp())
            .max()
            .unwrap_or(i64::MIN);

        if max_timestamp > self.last_output_watermark.timestamp() {
            self.last_output_watermark = Watermark::new(max_timestamp);
            output.emit_watermark(self.last_output_watermark);
        }
    }

    fn insert_aligned_subpartition(&mut self, subpartition_index: usize) {
        debug_assert!(self.subpartitions[subpartition_index].heap_index.is_none());
        let heap_index = self.aligned_subpartitions.len();
        self.aligned_subpartitions.push(subpartition_index);
        self.subpartitions[subpartition_index].heap_index = Some(heap_index);
        self.sift_up(heap_index);
    }

    fn remove_aligned_subpartition(&mut self, subpartition_index: usize) {
        let Some(heap_index) = self.subpartitions[subpartition_index].heap_index else {
            return;
        };

        let removed = self.aligned_subpartitions.swap_remove(heap_index);
        debug_assert_eq!(removed, subpartition_index);
        self.subpartitions[subpartition_index].heap_index = None;

        if heap_index < self.aligned_subpartitions.len() {
            let moved_subpartition = self.aligned_subpartitions[heap_index];
            self.subpartitions[moved_subpartition].heap_index = Some(heap_index);
            self.restore_heap(heap_index);
        }
    }

    fn adjust_aligned_subpartition(&mut self, subpartition_index: usize) {
        if let Some(heap_index) = self.subpartitions[subpartition_index].heap_index {
            // Watermarks only increase, so this item can only move toward the leaves.
            self.sift_down(heap_index);
        }
    }

    fn restore_heap(&mut self, heap_index: usize) {
        if heap_index > 0 {
            let parent_index = (heap_index - 1) / 2;
            let subpartition = self.aligned_subpartitions[heap_index];
            let parent = self.aligned_subpartitions[parent_index];
            if self.subpartition_precedes(subpartition, parent) {
                self.sift_up(heap_index);
                return;
            }
        }
        self.sift_down(heap_index);
    }

    fn sift_up(&mut self, mut heap_index: usize) {
        while heap_index > 0 {
            let parent_index = (heap_index - 1) / 2;
            let subpartition = self.aligned_subpartitions[heap_index];
            let parent = self.aligned_subpartitions[parent_index];
            if !self.subpartition_precedes(subpartition, parent) {
                break;
            }
            self.swap_heap_entries(heap_index, parent_index);
            heap_index = parent_index;
        }
    }

    fn sift_down(&mut self, mut heap_index: usize) {
        loop {
            let left_index = heap_index * 2 + 1;
            if left_index >= self.aligned_subpartitions.len() {
                break;
            }

            let right_index = left_index + 1;
            let smaller_child = if right_index < self.aligned_subpartitions.len()
                && self.subpartition_precedes(
                    self.aligned_subpartitions[right_index],
                    self.aligned_subpartitions[left_index],
                ) {
                right_index
            } else {
                left_index
            };

            if !self.subpartition_precedes(
                self.aligned_subpartitions[smaller_child],
                self.aligned_subpartitions[heap_index],
            ) {
                break;
            }

            self.swap_heap_entries(heap_index, smaller_child);
            heap_index = smaller_child;
        }
    }

    fn swap_heap_entries(&mut self, left_index: usize, right_index: usize) {
        self.aligned_subpartitions.swap(left_index, right_index);
        self.subpartitions[self.aligned_subpartitions[left_index]].heap_index = Some(left_index);
        self.subpartitions[self.aligned_subpartitions[right_index]].heap_index = Some(right_index);
    }

    fn subpartition_precedes(&self, left: usize, right: usize) -> bool {
        let left_watermark = self.subpartitions[left].watermark.timestamp();
        let right_watermark = self.subpartitions[right].watermark.timestamp();
        left_watermark < right_watermark || (left_watermark == right_watermark && left < right)
    }
}

#[derive(Clone, Debug)]
enum InputChannel {
    Single {
        subpartition_index: usize,
        status_index: usize,
    },
    Shared {
        status_indexes: HashMap<usize, usize>,
    },
}

impl InputChannel {
    fn subpartition_count(&self) -> usize {
        match self {
            Self::Single { .. } => 1,
            Self::Shared { status_indexes } => status_indexes.len(),
        }
    }

    fn single_status_index(&self) -> Option<usize> {
        match self {
            Self::Single { status_index, .. } => Some(*status_index),
            Self::Shared { .. } => None,
        }
    }

    fn status_index(&self, subpartition_index: usize) -> Option<usize> {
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
struct SubpartitionStatus {
    watermark: Watermark,
    status: WatermarkStatus,
    heap_index: Option<usize>,
}

impl SubpartitionStatus {
    const fn new(index: usize) -> Self {
        Self {
            watermark: Watermark::MIN,
            status: WatermarkStatus::Active,
            heap_index: Some(index),
        }
    }
}
