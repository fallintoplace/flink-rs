// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_core::{GlobalWindow, TimeWindow, Window};

#[test]
fn global_window_and_extreme_time_interval_keep_distinct_timestamp_semantics() {
    let global = GlobalWindow::new();
    let interval = TimeWindow::new(i64::MIN, i64::MAX).unwrap();

    assert_eq!(Window::max_timestamp(&global), i64::MAX);
    assert_eq!(Window::max_timestamp(&interval), i64::MAX - 1);
    assert!(interval.contains(i64::MIN));
    assert!(interval.contains(i64::MAX - 1));
    assert!(!interval.contains(i64::MAX));
}

#[test]
fn time_window_default_merge_keeps_cover_and_disjoint_rules() {
    let first = TimeWindow::new(0, 10).unwrap();
    let adjacent = TimeWindow::new(10, 20).unwrap();
    let separate = TimeWindow::new(21, 30).unwrap();

    assert_eq!(
        Window::merge(&first, &adjacent),
        Some(TimeWindow::new(0, 20).unwrap())
    );
    assert_eq!(Window::merge(&first, &separate), None);
}
