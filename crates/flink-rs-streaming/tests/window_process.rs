// SPDX-License-Identifier: MIT OR Apache-2.0
use std::time::Duration;

use flink_rs_streaming::{
    EventTimeSessionWindows, ExecutionEnvironment, ExecutionError, OperatorStage, StreamElement,
    StreamNodeKind, StreamRecord, TriggerContext, TriggerResult, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, Window, WindowTrigger,
};

struct Reading {
    site: char,
    value: i32,
}

#[test]
fn window_process_receives_key_and_context_and_emits_many_borrowed_values() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                Reading {
                    site: 'a',
                    value: 2,
                },
                1,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                Reading {
                    site: 'a',
                    value: 4,
                },
                2,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                Reading {
                    site: 'b',
                    value: 7,
                },
                3,
            )),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|reading| reading.site)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process(|key, context, readings| {
            readings
                .map(|reading| {
                    (
                        *key,
                        reading.value,
                        context.window().max_timestamp(),
                        context.current_watermark(),
                        context.current_processing_time(),
                    )
                })
                .collect::<Vec<_>>()
        });
    let process_node = processed.node_id();
    let collected = processed.collect_records();

    let report = environment.execute().unwrap();

    let values = collected.values().unwrap();
    assert_eq!(
        values
            .iter()
            .map(|record| {
                (
                    record.value().0,
                    record.value().1,
                    record.value().2,
                    record.value().3,
                    record.timestamp(),
                )
            })
            .collect::<Vec<_>>(),
        vec![
            ('a', 2, 9, 9, Some(9)),
            ('a', 4, 9, 9, Some(9)),
            ('b', 7, 9, 9, Some(9)),
        ]
    );
    assert!(values.iter().all(|record| record.value().4 > i64::MIN));
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == process_node)
            .unwrap()
            .kind(),
        StreamNodeKind::WindowProcess
    );
}

#[test]
fn window_process_preserves_input_order_when_sessions_merge() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 20), 20),
            StreamRecord::with_timestamp(('x', 0), 0),
            StreamRecord::with_timestamp(('x', 10), 10),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .process(|key, _context, records| {
            records.map(|(_, value)| (*key, *value)).collect::<Vec<_>>()
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 20), 29),
            StreamRecord::with_timestamp(('x', 0), 29),
            StreamRecord::with_timestamp(('x', 10), 29),
        ]
    );
}

#[test]
fn window_process_refires_with_late_records_before_cleanup() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 2)),
            StreamElement::Watermark(Watermark::new(14)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .process(|_, _, records| vec![records.map(|(_, value)| value).sum::<i32>()])
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 9),
            StreamRecord::with_timestamp(3, 9),
        ]
    );
}

struct FireAndPurge;

impl<T, W: Window> WindowTrigger<T, W> for FireAndPurge {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::FireAndPurge)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

#[test]
fn window_process_respects_fire_and_purge_results() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 2), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FireAndPurge)
        .unwrap()
        .process(|_, _, records| records.map(|(_, value)| *value).collect::<Vec<_>>())
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 9),
            StreamRecord::with_timestamp(2, 9),
        ]
    );
}

struct FireOnElement;

impl<T, W: Window> WindowTrigger<T, W> for FireOnElement {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

#[test]
fn window_process_context_has_the_current_processing_time() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 5);
    let collected = environment
        .from_records([StreamRecord::with_timestamp(('x', 7), 999)])
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(FireOnElement)
        .unwrap()
        .process(|_, context, records| {
            vec![(
                context.current_processing_time(),
                context.window().max_timestamp(),
                records.len(),
            )]
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp((5, 9, 1), 9)]
    );
}

#[test]
fn try_window_process_reports_the_input_record_on_callback_errors() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([StreamRecord::with_timestamp(('x', 1), 1)])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FireOnElement)
        .unwrap()
        .try_process(|_, _, _| Err::<Vec<i32>, _>("window process failed"));
    let process_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == process_node && message == "window process failed"
    ));
}

#[test]
fn try_window_process_reports_timer_callback_errors_without_a_record_index() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_process(|_, _, _| Err::<Vec<i32>, _>("window timer process failed"));
    let process_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == process_node && message == "window timer process failed"
    ));
}

#[test]
fn window_process_can_emit_no_values() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([StreamRecord::with_timestamp(('x', 1), 1)])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process(|_, _, _| Vec::<i32>::new())
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}
