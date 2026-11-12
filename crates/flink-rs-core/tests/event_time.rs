// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_core::{
    LatencyMarker, MAX_WINDOW_NUM, RecordAttributes, SlidingEventTimeWindows, StreamElement,
    StreamRecord, TimeWindow, TumblingEventTimeWindows, Watermark, WatermarkStatus, WindowError,
    WindowStagger, window_start_with_offset,
};

fn window(start: i64, end: i64) -> TimeWindow {
    TimeWindow::new(start, end).unwrap()
}

#[test]
fn record_map_preserves_timestamp_and_missing_timestamp() {
    let record = StreamRecord::with_timestamp(4, 123).map(|value| value.to_string());
    assert_eq!(record.value(), "4");
    assert_eq!(record.timestamp(), Some(123));

    let record = StreamRecord::new(4).map(|value| value + 1);
    assert_eq!(record.value(), &5);
    assert_eq!(record.timestamp(), None);
}

#[test]
fn latency_markers_and_record_attributes_keep_their_metadata() {
    let marker = LatencyMarker::new(123, u128::MAX, 7);
    assert_eq!(marker.marked_time(), 123);
    assert_eq!(marker.operator_id(), u128::MAX);
    assert_eq!(marker.subtask_index(), 7);
    assert_eq!(
        StreamElement::<i32>::LatencyMarker(marker),
        StreamElement::LatencyMarker(LatencyMarker::new(123, u128::MAX, 7))
    );

    let backlog = RecordAttributes::new(true);
    let current = RecordAttributes::new(false);
    assert!(backlog.is_backlog());
    assert!(!current.is_backlog());
    assert_eq!(
        StreamElement::<i32>::RecordAttributes(backlog),
        StreamElement::RecordAttributes(RecordAttributes::new(true))
    );
}

#[test]
fn stream_elements_carry_records_and_watermark_status() {
    let record = StreamRecord::with_timestamp("value", 7);
    assert_eq!(
        StreamElement::Record(record),
        StreamElement::Record(StreamRecord::with_timestamp("value", 7))
    );
    assert_eq!(Watermark::MIN.timestamp(), i64::MIN);
    assert_eq!(Watermark::MAX.timestamp(), i64::MAX);
    assert!(Watermark::new(-1) < Watermark::new(0));
    assert_eq!(
        StreamElement::<i32>::Watermark(Watermark::MAX),
        StreamElement::Watermark(Watermark::MAX)
    );
    assert_eq!(
        StreamElement::<i32>::WatermarkStatus(WatermarkStatus::Idle),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle)
    );
    assert!(WatermarkStatus::Idle.is_idle());
    assert!(WatermarkStatus::Active.is_active());
}

#[test]
fn time_window_uses_inclusive_start_and_exclusive_end() {
    let window = window(10, 20);
    assert!(window.contains(10));
    assert!(window.contains(19));
    assert!(!window.contains(20));
    assert_eq!(window.max_timestamp(), 19);
}

#[test]
fn time_window_merge_intersection_includes_adjacent_windows() {
    let first = window(10, 20);
    assert!(first.intersects(first));
    assert!(first.intersects(window(20, 30)));
    assert!(first.intersects(window(19, 22)));
    assert!(!first.intersects(window(21, 30)));
    assert_eq!(first.cover(window(20, 30)), window(10, 30));
}

#[test]
fn time_window_rejects_empty_or_reversed_bounds() {
    assert_eq!(
        TimeWindow::new(4, 4),
        Err(WindowError::InvalidWindowBounds { start: 4, end: 4 })
    );
    assert!(TimeWindow::new(5, 4).is_err());
}

#[test]
fn window_start_alignment_matches_flink_for_negative_and_positive_times() {
    let cases = [
        (-8, 0, 7, -14),
        (-7, 0, 7, -7),
        (-1, 0, 7, -7),
        (1, 0, 7, 0),
        (7, 0, 7, 7),
        (-10, 3, 7, -11),
        (1, 3, 7, -4),
        (3, 3, 7, 3),
        (-12, -2, 7, -16),
        (7, -2, 7, 5),
    ];

    for (timestamp, offset, interval, expected) in cases {
        assert_eq!(
            window_start_with_offset(timestamp, offset, interval),
            Ok(expected),
            "timestamp={timestamp}, offset={offset}, interval={interval}"
        );
    }
}

#[test]
fn window_start_rejects_non_positive_interval_and_reports_underflow() {
    assert_eq!(
        window_start_with_offset(0, 0, 0),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        window_start_with_offset(i64::MIN, 1, 2),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn window_start_alignment_obeys_bounds_over_a_small_signed_domain() {
    for interval in 1..=15 {
        for offset in -(interval - 1)..=(interval - 1) {
            for timestamp in -64..=64 {
                let start = window_start_with_offset(timestamp, offset, interval).unwrap();
                assert!(start <= timestamp);
                assert!(i128::from(timestamp) < i128::from(start) + i128::from(interval));
                assert_eq!(
                    (i128::from(start) - i128::from(offset)).rem_euclid(i128::from(interval)),
                    0
                );
            }
        }
    }
}

#[test]
fn tumbling_windows_assign_boundaries_and_offsets_like_flink() {
    let aligned = TumblingEventTimeWindows::new(5_000, 0).unwrap();
    assert_eq!(aligned.assign_window(Some(0)), Ok(window(0, 5_000)));
    assert_eq!(aligned.assign_window(Some(4_999)), Ok(window(0, 5_000)));
    assert_eq!(
        aligned.assign_window(Some(5_000)),
        Ok(window(5_000, 10_000))
    );

    let positive = TumblingEventTimeWindows::new(5_000, 100).unwrap();
    assert_eq!(positive.assign_window(Some(100)), Ok(window(100, 5_100)));
    assert_eq!(
        positive.assign_window(Some(5_100)),
        Ok(window(5_100, 10_100))
    );

    let negative = TumblingEventTimeWindows::new(5_000, -100).unwrap();
    assert_eq!(negative.assign_window(Some(0)), Ok(window(-100, 4_900)));
    assert_eq!(
        negative.assign_window(Some(4_900)),
        Ok(window(4_900, 9_900))
    );
}

#[test]
fn tumbling_windows_support_aligned_random_and_natural_staggering() {
    let assigner = TumblingEventTimeWindows::new(10, 0).unwrap();

    assert_eq!(
        assigner.assign_window_with_stagger(Some(25), WindowStagger::Aligned, 13, u64::MAX),
        Ok(window(20, 30))
    );
    assert_eq!(
        assigner.assign_window_with_stagger(Some(25), WindowStagger::Natural, 13, 0),
        Ok(window(23, 33))
    );
    assert_eq!(
        assigner.assign_window_with_stagger(Some(-1), WindowStagger::Natural, -7, 0),
        Ok(window(-7, 3))
    );
    assert_eq!(
        assigner.assign_window_with_stagger(Some(25), WindowStagger::Random, 0, 0),
        Ok(window(20, 30))
    );
    assert_eq!(
        assigner.assign_window_with_stagger(Some(25), WindowStagger::Random, 0, u64::MAX),
        Ok(window(19, 29))
    );
}

#[test]
fn tumbling_windows_align_negative_event_times() {
    let assigner = TumblingEventTimeWindows::new(7, 0).unwrap();
    assert_eq!(assigner.assign_window(Some(-1)), Ok(window(-7, 0)));
    assert_eq!(assigner.assign_window(Some(-7)), Ok(window(-7, 0)));
    assert_eq!(assigner.assign_window(Some(-8)), Ok(window(-14, -7)));
}

#[test]
fn tumbling_windows_reject_missing_timestamps_and_the_flink_sentinel() {
    let assigner = TumblingEventTimeWindows::new(5, 0).unwrap();
    assert_eq!(
        assigner.assign_window(None),
        Err(WindowError::MissingTimestamp)
    );
    assert_eq!(
        assigner.assign_window(Some(i64::MIN)),
        Err(WindowError::MissingTimestamp)
    );
}

#[test]
fn tumbling_windows_reject_invalid_sizes_and_offsets() {
    assert_eq!(
        TumblingEventTimeWindows::new(0, 0),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        TumblingEventTimeWindows::new(-1, 0),
        Err(WindowError::InvalidSize { size: -1 })
    );
    assert_eq!(
        TumblingEventTimeWindows::new(10, 10),
        Err(WindowError::InvalidOffset {
            offset: 10,
            interval: 10
        })
    );
    assert!(TumblingEventTimeWindows::new(10, i64::MIN).is_err());
}

#[test]
fn tumbling_windows_report_bounds_overflow() {
    let assigner = TumblingEventTimeWindows::new(10, 0).unwrap();
    assert_eq!(
        assigner.assign_window(Some(i64::MAX)),
        Err(WindowError::ArithmeticOverflow)
    );
    assert_eq!(
        TumblingEventTimeWindows::new(5, 0)
            .unwrap()
            .assign_window(Some(i64::MIN + 1)),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn sliding_windows_assign_all_overlapping_windows_in_descending_start_order() {
    let assigner = SlidingEventTimeWindows::new(5_000, 1_000, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(Some(0)).unwrap(),
        vec![
            window(0, 5_000),
            window(-1_000, 4_000),
            window(-2_000, 3_000),
            window(-3_000, 2_000),
            window(-4_000, 1_000),
        ]
    );
    assert_eq!(
        assigner.assign_windows(Some(5_000)).unwrap(),
        vec![
            window(5_000, 10_000),
            window(4_000, 9_000),
            window(3_000, 8_000),
            window(2_000, 7_000),
            window(1_000, 6_000),
        ]
    );
}

#[test]
fn sliding_windows_apply_positive_and_negative_offsets() {
    let positive = SlidingEventTimeWindows::new(5_000, 1_000, 100).unwrap();
    assert_eq!(
        positive.assign_windows(Some(100)).unwrap(),
        vec![
            window(100, 5_100),
            window(-900, 4_100),
            window(-1_900, 3_100),
            window(-2_900, 2_100),
            window(-3_900, 1_100),
        ]
    );

    let negative = SlidingEventTimeWindows::new(5_000, 1_000, -100).unwrap();
    assert_eq!(
        negative.assign_windows(Some(0)).unwrap(),
        vec![
            window(-100, 4_900),
            window(-1_100, 3_900),
            window(-2_100, 2_900),
            window(-3_100, 1_900),
            window(-4_100, 900),
        ]
    );
}

#[test]
fn sliding_windows_handle_negative_timestamps_and_size_smaller_than_slide() {
    let assigner = SlidingEventTimeWindows::new(10, 5, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(Some(-1)).unwrap(),
        vec![window(-5, 5), window(-10, 0)]
    );

    let sparse = SlidingEventTimeWindows::new(2, 5, 0).unwrap();
    assert_eq!(sparse.assign_windows(Some(0)).unwrap(), vec![window(0, 2)]);
    assert!(sparse.assign_windows(Some(-1)).unwrap().is_empty());
}

#[test]
fn sliding_window_assignment_reuses_and_clears_the_output_buffer() {
    let assigner = SlidingEventTimeWindows::new(10, 5, 0).unwrap();
    let mut windows = Vec::with_capacity(4);
    windows.push(window(100, 110));
    let allocation = windows.as_ptr();

    assigner.assign_windows_into(Some(0), &mut windows).unwrap();

    assert_eq!(windows, vec![window(0, 10), window(-5, 5)]);
    assert_eq!(windows.as_ptr(), allocation);

    assert_eq!(
        assigner.assign_windows_into(None, &mut windows),
        Err(WindowError::MissingTimestamp)
    );
    assert!(windows.is_empty());

    assert_eq!(
        assigner.assign_windows_into(Some(i64::MAX - 1), &mut windows),
        Err(WindowError::ArithmeticOverflow)
    );
    assert!(windows.is_empty());
}

#[test]
fn sliding_windows_reject_missing_timestamps_and_invalid_parameters() {
    let assigner = SlidingEventTimeWindows::new(10, 5, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(None),
        Err(WindowError::MissingTimestamp)
    );
    assert_eq!(
        assigner.assign_windows(Some(i64::MIN)),
        Err(WindowError::MissingTimestamp)
    );
    assert!(SlidingEventTimeWindows::new(0, 1, 0).is_err());
    assert!(SlidingEventTimeWindows::new(1, 0, 0).is_err());
    assert!(SlidingEventTimeWindows::new(1, -1, 0).is_err());
    assert!(SlidingEventTimeWindows::new(10, 5, 5).is_err());
    assert!(SlidingEventTimeWindows::new(10, 5, -5).is_err());
    assert!(SlidingEventTimeWindows::new(10, 5, i64::MIN).is_err());
}

#[test]
fn sliding_windows_enforce_flinks_fan_out_limit() {
    assert!(matches!(
        SlidingEventTimeWindows::new(MAX_WINDOW_NUM + 1, 1, 0),
        Err(WindowError::TooManyWindows { ratio, max })
            if ratio == MAX_WINDOW_NUM + 1 && max == MAX_WINDOW_NUM
    ));

    // Flink's guard is based on integer size / slide, so this boundary ratio is accepted.
    assert!(SlidingEventTimeWindows::new(MAX_WINDOW_NUM * 2 + 1, 2, 0).is_ok());
}

#[test]
fn sliding_windows_report_bounds_overflow() {
    let assigner = SlidingEventTimeWindows::new(10, 5, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(Some(i64::MAX - 1)),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn sliding_window_assignments_match_a_brute_force_reference() {
    for size in 1..=12 {
        for slide in 1..=8 {
            for offset in -(slide - 1)..=(slide - 1) {
                let assigner = SlidingEventTimeWindows::new(size, slide, offset).unwrap();

                for timestamp in -20..=20 {
                    let actual = assigner.assign_windows(Some(timestamp)).unwrap();
                    let mut expected = (-40..=20)
                        .filter(|start| {
                            start <= &timestamp
                                && timestamp < start + size
                                && (start - offset).rem_euclid(slide) == 0
                        })
                        .map(|start| window(start, start + size))
                        .collect::<Vec<_>>();
                    expected.sort_by_key(|window| std::cmp::Reverse(window.start()));

                    assert_eq!(
                        actual, expected,
                        "size={size}, slide={slide}, offset={offset}, timestamp={timestamp}"
                    );
                }
            }
        }
    }
}
