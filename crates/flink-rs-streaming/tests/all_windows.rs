// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, GlobalWindows, StreamRecord, TriggerContext, TriggerResult,
    TumblingEventTimeWindows, TumblingProcessingTimeWindows, WindowTrigger,
};

#[test]
fn event_time_window_all_combines_values_across_the_stream() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 1),
            StreamRecord::with_timestamp(2, 2),
            StreamRecord::with_timestamp(3, 11),
        ])
        .window_all(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(3, 9),
            StreamRecord::with_timestamp(3, 19),
        ]
    );
}

#[test]
fn global_window_all_emits_one_result_for_the_full_stream() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .window_all(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, i64::MAX)]
    );
}

struct FireEveryElement;

impl WindowTrigger<i32> for FireEveryElement {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

#[test]
fn processing_time_window_all_uses_one_shared_key() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 1);
    let result = environment
        .from_collection([1, 2, 3])
        .processing_time_window_all(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(FireEveryElement)
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 9),
            StreamRecord::with_timestamp(3, 9),
            StreamRecord::with_timestamp(6, 9),
        ]
    );
}
