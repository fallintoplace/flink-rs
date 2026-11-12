// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_core::{
    MAX_WINDOW_NUM, SlidingProcessingTimeWindows, TimeWindow, TumblingProcessingTimeWindows,
    WindowError, WindowStagger,
};

fn window(start: i64, end: i64) -> TimeWindow {
    TimeWindow::new(start, end).unwrap()
}

#[test]
fn tumbling_processing_windows_assign_boundaries_offsets_and_negative_times() {
    let aligned = TumblingProcessingTimeWindows::new(10, 0).unwrap();
    assert_eq!(aligned.assign_window(0), Ok(window(0, 10)));
    assert_eq!(aligned.assign_window(9), Ok(window(0, 10)));
    assert_eq!(aligned.assign_window(10), Ok(window(10, 20)));
    assert_eq!(aligned.assign_window(-1), Ok(window(-10, 0)));
    let sentinel_aligned = TumblingProcessingTimeWindows::new(8, 0).unwrap();
    assert_eq!(
        sentinel_aligned.assign_window(i64::MIN),
        Ok(window(i64::MIN, i64::MIN + 8))
    );

    let positive = TumblingProcessingTimeWindows::new(10, 2).unwrap();
    assert_eq!(positive.assign_window(2), Ok(window(2, 12)));
    assert_eq!(positive.assign_window(1), Ok(window(-8, 2)));

    let negative = TumblingProcessingTimeWindows::new(10, -2).unwrap();
    assert_eq!(negative.assign_window(0), Ok(window(-2, 8)));
    assert_eq!(negative.assign_window(-3), Ok(window(-12, -2)));
}

#[test]
fn tumbling_processing_windows_reject_invalid_parameters_and_overflow() {
    assert_eq!(
        TumblingProcessingTimeWindows::new(0, 0),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        TumblingProcessingTimeWindows::new(-1, 0),
        Err(WindowError::InvalidSize { size: -1 })
    );
    assert_eq!(
        TumblingProcessingTimeWindows::new(10, 10),
        Err(WindowError::InvalidOffset {
            offset: 10,
            interval: 10,
        })
    );
    assert!(TumblingProcessingTimeWindows::new(10, i64::MIN).is_err());

    let assigner = TumblingProcessingTimeWindows::new(10, 0).unwrap();
    assert_eq!(
        assigner.assign_window(i64::MAX),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn tumbling_processing_windows_keep_natural_stagger_from_its_initial_clock_sample() {
    let assigner = TumblingProcessingTimeWindows::new(10, 2).unwrap();
    assert_eq!(
        assigner.assign_window_with_stagger_at(29, 23, WindowStagger::Natural, 0),
        Ok(window(25, 35))
    );
    let staggered = TumblingProcessingTimeWindows::new(10, 0).unwrap();
    assert_eq!(
        staggered.assign_window_with_stagger(29, WindowStagger::Random, 0),
        Ok(window(20, 30))
    );
    assert_eq!(
        staggered.assign_window_with_stagger(25, WindowStagger::Random, u64::MAX),
        Ok(window(19, 29))
    );
}

#[test]
fn sliding_processing_windows_assign_all_overlapping_windows() {
    let assigner = SlidingProcessingTimeWindows::new(10, 5, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(0).unwrap(),
        vec![window(0, 10), window(-5, 5)]
    );
    assert_eq!(
        assigner.assign_windows(5).unwrap(),
        vec![window(5, 15), window(0, 10)]
    );
    assert_eq!(
        assigner.assign_windows(-1).unwrap(),
        vec![window(-5, 5), window(-10, 0)]
    );

    let sparse = SlidingProcessingTimeWindows::new(2, 5, 0).unwrap();
    assert_eq!(sparse.assign_windows(0).unwrap(), vec![window(0, 2)]);
    assert!(sparse.assign_windows(-1).unwrap().is_empty());

    let aligned_to_min = SlidingProcessingTimeWindows::new(4, 4, 0).unwrap();
    assert_eq!(
        aligned_to_min.assign_windows(i64::MIN).unwrap(),
        vec![window(i64::MIN, i64::MIN + 4)]
    );
}

#[test]
fn sliding_processing_window_assignment_reuses_the_output_buffer() {
    let assigner = SlidingProcessingTimeWindows::new(10, 5, 0).unwrap();
    let mut windows = Vec::with_capacity(4);
    windows.push(window(100, 110));
    let allocation = windows.as_ptr();

    assigner.assign_windows_into(0, &mut windows).unwrap();

    assert_eq!(windows, vec![window(0, 10), window(-5, 5)]);
    assert_eq!(windows.as_ptr(), allocation);
}

#[test]
fn sliding_processing_windows_validate_fan_out_and_integer_bounds() {
    assert!(SlidingProcessingTimeWindows::new(0, 1, 0).is_err());
    assert!(SlidingProcessingTimeWindows::new(1, 0, 0).is_err());
    assert!(SlidingProcessingTimeWindows::new(1, -1, 0).is_err());
    assert!(SlidingProcessingTimeWindows::new(10, 5, 5).is_err());
    assert!(SlidingProcessingTimeWindows::new(10, 5, -5).is_err());
    assert!(matches!(
        SlidingProcessingTimeWindows::new(MAX_WINDOW_NUM + 1, 1, 0),
        Err(WindowError::TooManyWindows { ratio, max })
            if ratio == MAX_WINDOW_NUM + 1 && max == MAX_WINDOW_NUM
    ));

    let assigner = SlidingProcessingTimeWindows::new(10, 5, 0).unwrap();
    assert_eq!(
        assigner.assign_windows(i64::MAX - 1),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn sliding_processing_window_assignments_match_a_brute_force_reference() {
    for size in 1..=12 {
        for slide in 1..=8 {
            for offset in -(slide - 1)..=(slide - 1) {
                let assigner = SlidingProcessingTimeWindows::new(size, slide, offset).unwrap();

                for timestamp in -20..=20 {
                    let actual = assigner.assign_windows(timestamp).unwrap();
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
