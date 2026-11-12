// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep event-time and processing-time assigner adapters together.

use super::*;

impl<T, A, W: Window> WindowAssigner<T, W> for EventTimeAssignerAdapter<A>
where
    A: EventTimeWindowAssigner<T, W>,
{
    fn time_domain(&self) -> WindowTimeDomain {
        EventTimeWindowAssigner::time_domain(&self.0)
    }

    fn assign_windows_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<Vec<W>, WindowError> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_windows(&self.0, value, event_timestamp)
        } else {
            EventTimeWindowAssigner::assign_windows_with_stagger(
                &self.0,
                value,
                event_timestamp,
                stagger,
                stagger_processing_time,
                random_sample,
            )
        }
    }

    fn assign_windows_into_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
        windows: &mut Vec<W>,
    ) -> Result<(), WindowError> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_windows_into(&self.0, value, event_timestamp, windows)
        } else {
            EventTimeWindowAssigner::assign_windows_with_stagger_into(
                &self.0,
                value,
                event_timestamp,
                stagger,
                stagger_processing_time,
                random_sample,
                windows,
            )
        }
    }

    fn assign_single_window_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        _stagger_processing_time: i64,
        stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<W, WindowError>> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_single_window(&self.0, value, event_timestamp)
        } else {
            None
        }
    }

    fn assigns_multiple_windows(&self) -> bool {
        EventTimeWindowAssigner::assigns_multiple_windows(&self.0)
    }

    fn is_merging(&self) -> bool {
        EventTimeWindowAssigner::is_merging(&self.0)
    }

    fn merge_window(&self, candidate: W, existing: W) -> Option<W> {
        EventTimeWindowAssigner::merge_window(&self.0, candidate, existing)
    }
}

impl<T> WindowAssigner<T> for TumblingProcessingTimeWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        let window = if stagger == WindowStagger::Aligned {
            self.assign_window(current_processing_time)?
        } else {
            self.assign_window_with_stagger_at(
                current_processing_time,
                stagger_processing_time,
                stagger,
                random_sample,
            )?
        };
        Ok(vec![window])
    }

    fn assign_single_window_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<TimeWindow, WindowError>> {
        (stagger == WindowStagger::Aligned).then(|| self.assign_window(current_processing_time))
    }
}

impl<T> ProcessingTimeWindowAssigner<T> for TumblingProcessingTimeWindows {}

impl<T> WindowAssigner<T> for SlidingProcessingTimeWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assigns_multiple_windows(&self) -> bool {
        true
    }

    fn assign_windows_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_windows(current_processing_time)
    }

    fn assign_windows_into_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
        windows: &mut Vec<TimeWindow>,
    ) -> Result<(), WindowError> {
        self.assign_windows_into(current_processing_time, windows)
    }
}

impl<T> ProcessingTimeWindowAssigner<T> for SlidingProcessingTimeWindows {}

impl<T> EventTimeWindowAssigner<T> for TumblingEventTimeWindows {
    fn assign_windows(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(timestamp).map(|window| vec![window])
    }

    fn assign_single_window(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(timestamp))
    }

    fn assign_windows_with_stagger(
        &self,
        _value: &T,
        timestamp: Option<i64>,
        stagger: WindowStagger,
        current_processing_time: i64,
        random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window_with_stagger(timestamp, stagger, current_processing_time, random_sample)
            .map(|window| vec![window])
    }
}

impl<T> EventTimeWindowAssigner<T> for SlidingEventTimeWindows {
    fn assigns_multiple_windows(&self) -> bool {
        true
    }

    fn assign_windows(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        SlidingEventTimeWindows::assign_windows(*self, timestamp)
    }

    fn assign_windows_into(
        &self,
        _value: &T,
        timestamp: Option<i64>,
        windows: &mut Vec<TimeWindow>,
    ) -> Result<(), WindowError> {
        SlidingEventTimeWindows::assign_windows_into(*self, timestamp, windows)
    }
}
