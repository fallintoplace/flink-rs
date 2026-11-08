// SPDX-License-Identifier: MIT OR Apache-2.0
//! Combines watermarks from multiple active inputs.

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
        }
    }
}

impl Error for WatermarkValveError {}

/// Tracks watermarks and idle status for one input channel per subpartition.
///
/// The valve emits the minimum watermark across aligned active channels. When a
/// channel becomes idle it no longer holds back progress. A reactivated channel
/// is ignored until its watermark catches up with the last output watermark.
#[derive(Clone, Debug)]
pub struct StatusWatermarkValve {
    channels: Vec<ChannelStatus>,
    // Indexed min-heap: watermark updates and status changes stay O(log n) without per-event allocation.
    aligned_channels: Vec<usize>,
    last_output_watermark: Watermark,
    last_output_status: WatermarkStatus,
}

impl StatusWatermarkValve {
    /// Creates a valve for `input_channels` channels.
    ///
    /// Every channel starts active, aligned, and at [`Watermark::MIN`].
    pub fn new(input_channels: usize) -> Self {
        let channels = (0..input_channels)
            .map(ChannelStatus::new)
            .collect::<Vec<_>>();
        let aligned_channels = (0..input_channels).collect();

        Self {
            channels,
            aligned_channels,
            last_output_watermark: Watermark::MIN,
            last_output_status: WatermarkStatus::Active,
        }
    }

    /// Returns the number of input channels tracked by this valve.
    pub fn input_channel_count(&self) -> usize {
        self.channels.len()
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
    /// callbacks are made only when the aggregate watermark advances.
    pub fn input_watermark(
        &mut self,
        channel_index: usize,
        watermark: Watermark,
        output: &mut impl WatermarkValveOutput,
    ) -> Result<(), WatermarkValveError> {
        let channel = self.channel(channel_index)?;
        if self.last_output_status.is_idle() || channel.status.is_idle() {
            return Ok(());
        }

        let previous_watermark = channel.watermark;
        let was_aligned = channel.heap_index.is_some();
        if watermark <= previous_watermark {
            return Ok(());
        }

        let caught_up = watermark >= self.last_output_watermark;
        self.channels[channel_index].watermark = watermark;
        if was_aligned {
            self.adjust_aligned_channel(channel_index);
        } else if caught_up {
            self.insert_aligned_channel(channel_index);
        }

        self.emit_new_min_watermark(output);
        Ok(())
    }

    /// Feeds an active or idle signal from one input channel into the valve.
    ///
    /// When every channel becomes idle, the valve first emits the maximum
    /// watermark seen on any channel, then emits the idle status. Reactivation
    /// emits the active status before any resulting watermark.
    pub fn input_watermark_status(
        &mut self,
        channel_index: usize,
        status: WatermarkStatus,
        output: &mut impl WatermarkValveOutput,
    ) -> Result<(), WatermarkValveError> {
        let current_status = self.channel(channel_index)?.status;
        if current_status == status {
            return Ok(());
        }

        match status {
            WatermarkStatus::Idle => {
                let channel = &mut self.channels[channel_index];
                let was_aligned = channel.heap_index.is_some();
                channel.status = WatermarkStatus::Idle;

                if was_aligned {
                    self.remove_aligned_channel(channel_index);
                }

                if self.channels.iter().all(|channel| channel.status.is_idle()) {
                    self.emit_max_watermark(output);
                    self.last_output_status = WatermarkStatus::Idle;
                    output.emit_watermark_status(WatermarkStatus::Idle);
                } else {
                    self.emit_new_min_watermark(output);
                }
            }
            WatermarkStatus::Active => {
                let watermark = self.channels[channel_index].watermark;
                let caught_up = watermark >= self.last_output_watermark;
                let channel = &mut self.channels[channel_index];
                channel.status = WatermarkStatus::Active;
                if caught_up {
                    self.insert_aligned_channel(channel_index);
                }

                if self.last_output_status.is_idle() {
                    self.last_output_status = WatermarkStatus::Active;
                    output.emit_watermark_status(WatermarkStatus::Active);
                }

                self.emit_new_min_watermark(output);
            }
        }

        Ok(())
    }

    fn channel(&self, index: usize) -> Result<&ChannelStatus, WatermarkValveError> {
        self.channels
            .get(index)
            .ok_or(WatermarkValveError::InvalidChannelIndex {
                index,
                input_channels: self.channels.len(),
            })
    }

    fn emit_new_min_watermark(&mut self, output: &mut impl WatermarkValveOutput) {
        let Some(&channel_index) = self.aligned_channels.first() else {
            return;
        };
        let timestamp = self.channels[channel_index].watermark.timestamp();

        if timestamp > self.last_output_watermark.timestamp() {
            self.last_output_watermark = Watermark::new(timestamp);
            output.emit_watermark(self.last_output_watermark);
        }
    }

    fn emit_max_watermark(&mut self, output: &mut impl WatermarkValveOutput) {
        let max_timestamp = self
            .channels
            .iter()
            .map(|channel| channel.watermark.timestamp())
            .max()
            .unwrap_or(i64::MIN);

        if max_timestamp > self.last_output_watermark.timestamp() {
            self.last_output_watermark = Watermark::new(max_timestamp);
            output.emit_watermark(self.last_output_watermark);
        }
    }

    fn insert_aligned_channel(&mut self, channel_index: usize) {
        debug_assert!(self.channels[channel_index].heap_index.is_none());
        let heap_index = self.aligned_channels.len();
        self.aligned_channels.push(channel_index);
        self.channels[channel_index].heap_index = Some(heap_index);
        self.sift_up(heap_index);
    }

    fn remove_aligned_channel(&mut self, channel_index: usize) {
        let Some(heap_index) = self.channels[channel_index].heap_index else {
            return;
        };

        let removed = self.aligned_channels.swap_remove(heap_index);
        debug_assert_eq!(removed, channel_index);
        self.channels[channel_index].heap_index = None;

        if heap_index < self.aligned_channels.len() {
            let moved_channel = self.aligned_channels[heap_index];
            self.channels[moved_channel].heap_index = Some(heap_index);
            self.restore_heap(heap_index);
        }
    }

    fn adjust_aligned_channel(&mut self, channel_index: usize) {
        if let Some(heap_index) = self.channels[channel_index].heap_index {
            // Watermarks only increase, so this item can only move toward the leaves.
            self.sift_down(heap_index);
        }
    }

    fn restore_heap(&mut self, heap_index: usize) {
        if heap_index > 0 {
            let parent_index = (heap_index - 1) / 2;
            let channel = self.aligned_channels[heap_index];
            let parent = self.aligned_channels[parent_index];
            if self.channel_precedes(channel, parent) {
                self.sift_up(heap_index);
                return;
            }
        }
        self.sift_down(heap_index);
    }

    fn sift_up(&mut self, mut heap_index: usize) {
        while heap_index > 0 {
            let parent_index = (heap_index - 1) / 2;
            let channel = self.aligned_channels[heap_index];
            let parent = self.aligned_channels[parent_index];
            if !self.channel_precedes(channel, parent) {
                break;
            }
            self.swap_heap_entries(heap_index, parent_index);
            heap_index = parent_index;
        }
    }

    fn sift_down(&mut self, mut heap_index: usize) {
        loop {
            let left_index = heap_index * 2 + 1;
            if left_index >= self.aligned_channels.len() {
                break;
            }

            let right_index = left_index + 1;
            let smaller_child = if right_index < self.aligned_channels.len()
                && self.channel_precedes(
                    self.aligned_channels[right_index],
                    self.aligned_channels[left_index],
                ) {
                right_index
            } else {
                left_index
            };

            if !self.channel_precedes(
                self.aligned_channels[smaller_child],
                self.aligned_channels[heap_index],
            ) {
                break;
            }

            self.swap_heap_entries(heap_index, smaller_child);
            heap_index = smaller_child;
        }
    }

    fn swap_heap_entries(&mut self, left_index: usize, right_index: usize) {
        self.aligned_channels.swap(left_index, right_index);
        self.channels[self.aligned_channels[left_index]].heap_index = Some(left_index);
        self.channels[self.aligned_channels[right_index]].heap_index = Some(right_index);
    }

    fn channel_precedes(&self, left: usize, right: usize) -> bool {
        let left_watermark = self.channels[left].watermark.timestamp();
        let right_watermark = self.channels[right].watermark.timestamp();
        left_watermark < right_watermark || (left_watermark == right_watermark && left < right)
    }
}

#[derive(Clone, Copy, Debug)]
struct ChannelStatus {
    watermark: Watermark,
    status: WatermarkStatus,
    heap_index: Option<usize>,
}

impl ChannelStatus {
    const fn new(index: usize) -> Self {
        Self {
            watermark: Watermark::MIN,
            status: WatermarkStatus::Active,
            heap_index: Some(index),
        }
    }
}
