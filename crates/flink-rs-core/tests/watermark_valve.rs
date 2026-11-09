// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_core::{
    StatusWatermarkValve, Watermark, WatermarkStatus, WatermarkValveError, WatermarkValveOutput,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Watermark(i64),
    Status(WatermarkStatus),
}

#[derive(Default)]
struct Collector(Vec<Event>);

impl Collector {
    fn take(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.0)
    }
}

impl WatermarkValveOutput for Collector {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.push(Event::Watermark(watermark.timestamp()));
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) {
        self.0.push(Event::Status(status));
    }
}

fn watermark(
    valve: &mut StatusWatermarkValve,
    collector: &mut Collector,
    channel: usize,
    timestamp: i64,
) -> Vec<Event> {
    valve
        .input_watermark(channel, Watermark::new(timestamp), collector)
        .unwrap();
    collector.take()
}

fn subpartition_watermark(
    valve: &mut StatusWatermarkValve,
    collector: &mut Collector,
    channel: usize,
    subpartition: usize,
    timestamp: i64,
) -> Vec<Event> {
    valve
        .input_subpartition_watermark(channel, subpartition, Watermark::new(timestamp), collector)
        .unwrap();
    collector.take()
}

fn status(
    valve: &mut StatusWatermarkValve,
    collector: &mut Collector,
    channel: usize,
    status: WatermarkStatus,
) -> Vec<Event> {
    valve
        .input_watermark_status(channel, status, collector)
        .unwrap();
    collector.take()
}

fn watermark_event(timestamp: i64) -> Vec<Event> {
    vec![Event::Watermark(timestamp)]
}

#[test]
fn single_input_emits_only_increasing_watermarks() {
    let mut valve = StatusWatermarkValve::new(1);
    let mut collector = Collector::default();

    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 0),
        watermark_event(0)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 25),
        watermark_event(25)
    );
    assert!(watermark(&mut valve, &mut collector, 0, 18).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 42),
        watermark_event(42)
    );
}

#[test]
fn duplicate_status_signals_do_not_emit_repeated_output() {
    let mut valve = StatusWatermarkValve::new(1);
    let mut collector = Collector::default();

    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Active).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        vec![Event::Status(WatermarkStatus::Idle)]
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Active),
        vec![Event::Status(WatermarkStatus::Active)]
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Active).is_empty());
}

#[test]
fn watermarks_are_ignored_while_an_input_is_idle() {
    let mut valve = StatusWatermarkValve::new(1);
    let mut collector = Collector::default();

    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 25),
        watermark_event(25)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        vec![Event::Status(WatermarkStatus::Idle)]
    );
    assert!(watermark(&mut valve, &mut collector, 0, 40).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Active),
        vec![Event::Status(WatermarkStatus::Active)]
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 42),
        watermark_event(42)
    );
}

#[test]
fn multiple_inputs_wait_for_the_slowest_active_channel() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 25).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 10).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 17),
        watermark_event(10)
    );
    assert!(watermark(&mut valve, &mut collector, 0, 12).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 8).is_empty());
    assert!(watermark(&mut valve, &mut collector, 2, 15).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 1, 18),
        watermark_event(17)
    );
}

#[test]
fn shared_input_channels_track_each_subpartition_watermark_independently() {
    let mut valve = StatusWatermarkValve::with_subpartitions(vec![vec![2, 7], vec![4]]).unwrap();
    let mut collector = Collector::default();

    assert_eq!(valve.input_channel_count(), 2);
    assert_eq!(valve.input_subpartition_count(), 3);
    assert!(subpartition_watermark(&mut valve, &mut collector, 0, 2, 20).is_empty());
    assert!(subpartition_watermark(&mut valve, &mut collector, 0, 7, 23).is_empty());
    assert_eq!(
        subpartition_watermark(&mut valve, &mut collector, 1, 4, 18),
        watermark_event(18)
    );
    assert!(subpartition_watermark(&mut valve, &mut collector, 0, 2, 25).is_empty());
    assert_eq!(
        subpartition_watermark(&mut valve, &mut collector, 1, 4, 26),
        watermark_event(23)
    );
    assert_eq!(
        subpartition_watermark(&mut valve, &mut collector, 0, 7, 24),
        watermark_event(24)
    );
    assert!(subpartition_watermark(&mut valve, &mut collector, 0, 7, 22).is_empty());
}

#[test]
fn shared_input_channels_require_subpartition_watermarks_and_reject_statuses() {
    let mut valve = StatusWatermarkValve::with_subpartitions(vec![vec![2, 7], vec![4]]).unwrap();
    let mut collector = Collector::default();

    assert_eq!(
        valve.input_watermark(0, Watermark::new(20), &mut collector),
        Err(WatermarkValveError::SubpartitionIndexRequired {
            channel_index: 0,
            subpartition_count: 2,
        })
    );
    assert_eq!(
        valve.input_subpartition_watermark(0, 8, Watermark::new(20), &mut collector),
        Err(WatermarkValveError::InvalidSubpartitionIndex {
            channel_index: 0,
            subpartition_index: 8,
        })
    );
    assert_eq!(
        valve.input_watermark_status(1, WatermarkStatus::Idle, &mut collector),
        Err(WatermarkValveError::WatermarkStatusUnsupportedForSharedInput)
    );
    assert!(collector.0.is_empty());
}

#[test]
fn subpartition_configuration_rejects_empty_and_duplicate_indexes() {
    assert!(matches!(
        StatusWatermarkValve::with_subpartitions(vec![vec![], vec![3]]),
        Err(WatermarkValveError::EmptyInputChannel { channel_index: 0 })
    ));
    assert!(matches!(
        StatusWatermarkValve::with_subpartitions(vec![vec![3, 3]]),
        Err(WatermarkValveError::DuplicateSubpartitionIndex {
            channel_index: 0,
            subpartition_index: 3,
        })
    ));
    assert!(StatusWatermarkValve::with_subpartitions(vec![vec![3], vec![3]]).is_ok());
}

#[test]
fn single_subpartition_channels_keep_channel_level_apis() {
    let mut valve = StatusWatermarkValve::with_subpartitions(vec![vec![9]]).unwrap();
    let mut collector = Collector::default();

    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 25),
        watermark_event(25)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        vec![Event::Status(WatermarkStatus::Idle)]
    );
}

#[test]
fn indexed_heap_tracks_the_minimum_across_many_watermark_updates() {
    let mut valve = StatusWatermarkValve::new(8);
    let mut collector = Collector::default();

    for (channel, timestamp) in [80, 30, 70, 10, 60, 20, 50, 40].into_iter().enumerate() {
        let expected = if channel == 7 {
            watermark_event(10)
        } else {
            Vec::new()
        };
        assert_eq!(
            watermark(&mut valve, &mut collector, channel, timestamp),
            expected
        );
    }

    assert_eq!(
        watermark(&mut valve, &mut collector, 3, 100),
        watermark_event(20)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 5, 110),
        watermark_event(30)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 1, 120),
        watermark_event(40)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 7, 130),
        watermark_event(50)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 6, WatermarkStatus::Idle),
        watermark_event(60)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 4, WatermarkStatus::Idle),
        watermark_event(70)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(80)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 140),
        watermark_event(100)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 3, 160),
        watermark_event(110)
    );
}

#[test]
fn max_watermark_waits_for_every_active_input() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, i64::MAX).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, i64::MAX).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, i64::MAX),
        watermark_event(i64::MAX)
    );
    assert!(watermark(&mut valve, &mut collector, 2, i64::MAX).is_empty());
}

#[test]
fn an_idle_channel_no_longer_holds_back_watermark_progress() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 15).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 10).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(10)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 1, 18),
        watermark_event(15)
    );
    assert_eq!(
        watermark(&mut valve, &mut collector, 0, 20),
        watermark_event(18)
    );
}

#[test]
fn watermarks_advance_as_channels_become_idle_individually() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 25).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 10).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 17),
        watermark_event(10)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 1, WatermarkStatus::Idle),
        watermark_event(17)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(25)
    );
}

#[test]
fn all_idle_flushes_the_maximum_watermark_before_idle_status() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 5).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 3),
        watermark_event(3)
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        vec![Event::Watermark(10), Event::Status(WatermarkStatus::Idle),]
    );
}

#[test]
fn final_watermark_is_independent_of_the_order_inputs_become_idle() {
    fn finish(order: [usize; 3]) -> Vec<Event> {
        let mut valve = StatusWatermarkValve::new(3);
        let mut collector = Collector::default();
        watermark(&mut valve, &mut collector, 0, 10);
        watermark(&mut valve, &mut collector, 1, 5);
        watermark(&mut valve, &mut collector, 2, 3);

        let mut events = Vec::new();
        for channel in order {
            events.extend(status(
                &mut valve,
                &mut collector,
                channel,
                WatermarkStatus::Idle,
            ));
        }
        events
    }

    let first = finish([0, 1, 2]);
    let second = finish([2, 1, 0]);
    let last_watermark = |events: &[Event]| {
        events
            .iter()
            .filter_map(|event| match event {
                Event::Watermark(timestamp) => Some(*timestamp),
                Event::Status(_) => None,
            })
            .next_back()
    };

    assert_eq!(last_watermark(&first), Some(10));
    assert_eq!(last_watermark(&second), Some(10));
    assert_eq!(first.last(), Some(&Event::Status(WatermarkStatus::Idle)));
    assert_eq!(second.last(), Some(&Event::Status(WatermarkStatus::Idle)));
}

#[test]
fn all_idle_flush_includes_an_unaligned_channels_watermark() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 100).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 50).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 70),
        watermark_event(50)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 1, WatermarkStatus::Idle),
        watermark_event(70)
    );
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Active).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 60).is_empty());
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert!(status(&mut valve, &mut collector, 2, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 1, WatermarkStatus::Idle),
        vec![Event::Watermark(100), Event::Status(WatermarkStatus::Idle),]
    );
}

#[test]
fn reactivated_channel_catches_up_before_it_affects_the_minimum() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 7).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 3),
        watermark_event(3)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(7)
    );
    assert!(status(&mut valve, &mut collector, 2, WatermarkStatus::Active).is_empty());
    assert!(watermark(&mut valve, &mut collector, 2, 5).is_empty());
    assert!(watermark(&mut valve, &mut collector, 2, 9).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 1, 12),
        watermark_event(9)
    );
}

#[test]
fn unaligned_active_channels_do_not_advance_the_watermark() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 7).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(7)
    );
    assert!(status(&mut valve, &mut collector, 2, WatermarkStatus::Active).is_empty());
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Idle).is_empty());
    assert_eq!(valve.last_output_watermark(), Watermark::new(7));
}

#[test]
fn an_unaligned_channel_can_become_idle_without_changing_progress() {
    let mut valve = StatusWatermarkValve::new(2);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 7).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 1, 10),
        watermark_event(7)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        watermark_event(10)
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Active).is_empty());
    assert!(watermark(&mut valve, &mut collector, 0, 9).is_empty());
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert_eq!(valve.last_output_watermark(), Watermark::new(10));
}

#[test]
fn reactivated_aligned_channel_can_advance_when_it_is_the_only_aligned_channel() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 7).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        watermark_event(7)
    );
    assert!(status(&mut valve, &mut collector, 2, WatermarkStatus::Active).is_empty());
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Active),
        watermark_event(10)
    );
    assert_eq!(valve.last_output_watermark(), Watermark::new(10));
}

#[test]
fn reactivated_high_watermark_advances_and_is_not_flushed_twice() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 20).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 30),
        watermark_event(10)
    );

    assert!(status(&mut valve, &mut collector, 2, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        watermark_event(20)
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Active).is_empty());
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Idle).is_empty());

    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Active),
        watermark_event(30)
    );
    assert!(status(&mut valve, &mut collector, 0, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        vec![Event::Status(WatermarkStatus::Idle)]
    );
}

#[test]
fn all_idle_reactivation_emits_active_status_without_regressing_watermarks() {
    let mut valve = StatusWatermarkValve::new(3);
    let mut collector = Collector::default();

    assert!(watermark(&mut valve, &mut collector, 0, 10).is_empty());
    assert!(watermark(&mut valve, &mut collector, 1, 20).is_empty());
    assert_eq!(
        watermark(&mut valve, &mut collector, 2, 30),
        watermark_event(10)
    );
    assert!(status(&mut valve, &mut collector, 1, WatermarkStatus::Idle).is_empty());
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Idle),
        watermark_event(30)
    );
    assert_eq!(
        status(&mut valve, &mut collector, 2, WatermarkStatus::Idle),
        vec![Event::Status(WatermarkStatus::Idle)]
    );
    assert_eq!(
        status(&mut valve, &mut collector, 0, WatermarkStatus::Active),
        vec![Event::Status(WatermarkStatus::Active)]
    );
    assert_eq!(valve.last_output_watermark(), Watermark::new(30));
    assert_eq!(valve.last_output_status(), WatermarkStatus::Active);
}

#[test]
fn invalid_channel_indexes_return_an_error_without_panicking() {
    let mut valve = StatusWatermarkValve::new(2);
    let mut collector = Collector::default();

    assert_eq!(
        valve.input_watermark(2, Watermark::new(1), &mut collector),
        Err(WatermarkValveError::InvalidChannelIndex {
            index: 2,
            input_channels: 2,
        })
    );
    assert_eq!(
        valve.input_watermark_status(usize::MAX, WatermarkStatus::Idle, &mut collector),
        Err(WatermarkValveError::InvalidChannelIndex {
            index: usize::MAX,
            input_channels: 2,
        })
    );
    assert!(collector.0.is_empty());
}
