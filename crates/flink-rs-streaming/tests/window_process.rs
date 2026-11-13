// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    EventTimeSessionWindows, ExecutionEnvironment, ExecutionError, OperatorStage, OutputTag,
    PollingSource, PollingSourcePoll, RichWindowProcessFunction, StreamElement, StreamNodeKind,
    StreamRecord, TriggerContext, TriggerResult, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, Window, WindowContents, WindowProcessContext,
    WindowTrigger,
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
fn window_process_emits_multiple_typed_side_outputs_with_window_timestamps() {
    let environment = ExecutionEnvironment::new();
    let summary_tag = OutputTag::<String>::new("summary");
    let count_tag = OutputTag::<usize>::new("count");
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
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|reading| reading.site)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process({
            let summary_tag = summary_tag.clone();
            let count_tag = count_tag.clone();
            move |key, context, readings| {
                let readings = readings.collect::<Vec<_>>();
                let total = readings.iter().map(|reading| reading.value).sum::<i32>();
                context.output(&summary_tag, format!("{key}:{total}"));
                context.output(&count_tag, readings.len());
                vec![total]
            }
        });
    let main = processed.collect_records();
    let summaries = processed.get_side_output(&summary_tag).collect_records();
    let counts = processed.get_side_output(&count_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 9)]
    );
    assert_eq!(
        summaries.values().unwrap(),
        vec![StreamRecord::with_timestamp("a:6".to_owned(), 9)]
    );
    assert_eq!(
        counts.values().unwrap(),
        vec![StreamRecord::with_timestamp(2, 9)]
    );
}

#[test]
fn rich_window_process_can_emit_side_outputs() {
    struct RichFunction {
        tag: OutputTag<String>,
    }

    impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, i32> for RichFunction {
        fn process(
            &mut self,
            key: &char,
            context: WindowProcessContext<'_, W>,
            contents: WindowContents<'_, (char, i32)>,
        ) -> Result<Vec<i32>, String> {
            let total = contents.map(|(_, value)| *value).sum::<i32>();
            context.output(&self.tag, format!("{key}:{total}"));
            Ok(vec![total])
        }
    }

    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<String>::new("rich-summary");
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 5), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process_rich({
            let tag = tag.clone();
            move || RichFunction { tag: tag.clone() }
        });
    let main = processed.collect_records();
    let side = processed.get_side_output(&tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![StreamRecord::with_timestamp(5, 9)]
    );
    assert_eq!(
        side.values().unwrap(),
        vec![StreamRecord::with_timestamp("x:5".to_owned(), 9)]
    );
}

struct ClearingRichWindowProcess {
    tag: Option<OutputTag<String>>,
    clear_events: Arc<Mutex<Vec<(i64, i64)>>>,
}

impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, i32> for ClearingRichWindowProcess {
    fn process(
        &mut self,
        _key: &char,
        _context: WindowProcessContext<'_, W>,
        contents: WindowContents<'_, (char, i32)>,
    ) -> Result<Vec<i32>, String> {
        Ok(vec![contents.map(|(_, value)| *value).sum()])
    }

    fn clear(&mut self, context: WindowProcessContext<'_, W>) -> Result<(), String> {
        self.clear_events.lock().unwrap().push((
            context.window().max_timestamp(),
            context.current_watermark(),
        ));
        if let Some(tag) = &self.tag {
            context.output(
                tag,
                format!(
                    "{}:{}",
                    context.window().max_timestamp(),
                    context.current_watermark()
                ),
            );
        }
        Ok(())
    }
}

struct ProcessingTimeClearingRichWindowProcess {
    clear_events: Arc<Mutex<Vec<(i64, i64)>>>,
}

impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, i32>
    for ProcessingTimeClearingRichWindowProcess
{
    fn process(
        &mut self,
        _key: &char,
        _context: WindowProcessContext<'_, W>,
        contents: WindowContents<'_, (char, i32)>,
    ) -> Result<Vec<i32>, String> {
        Ok(vec![contents.map(|(_, value)| *value).sum()])
    }

    fn clear(&mut self, context: WindowProcessContext<'_, W>) -> Result<(), String> {
        self.clear_events.lock().unwrap().push((
            context.window().max_timestamp(),
            context.current_processing_time(),
        ));
        Ok(())
    }
}

#[test]
fn rich_window_process_clears_purged_windows_and_emits_side_outputs() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<String>::new("window-clear");
    let function_tag = tag.clone();
    let clear_events = Arc::new(Mutex::new(Vec::new()));
    let function_clear_events = Arc::clone(&clear_events);
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 5), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FireAndPurge)
        .unwrap()
        .process_rich(move || ClearingRichWindowProcess {
            tag: Some(function_tag.clone()),
            clear_events: Arc::clone(&function_clear_events),
        });
    let main = processed.collect_records();
    let cleared = processed.get_side_output(&tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![StreamRecord::with_timestamp(5, 9)]
    );
    assert_eq!(
        cleared.values().unwrap(),
        vec![StreamRecord::with_timestamp("9:9".to_owned(), 9)]
    );
    assert_eq!(*clear_events.lock().unwrap(), vec![(9, 9)]);
}

#[test]
fn rich_window_process_clears_after_allowed_lateness() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<String>::new("window-clear");
    let function_tag = tag.clone();
    let clear_events = Arc::new(Mutex::new(Vec::new()));
    let function_clear_events = Arc::clone(&clear_events);
    let processed = environment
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
        .process_rich(move || ClearingRichWindowProcess {
            tag: Some(function_tag.clone()),
            clear_events: Arc::clone(&function_clear_events),
        });
    let cleared = processed.get_side_output(&tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        cleared.values().unwrap(),
        vec![StreamRecord::with_timestamp("9:14".to_owned(), 9)]
    );
    assert_eq!(*clear_events.lock().unwrap(), vec![(9, 14)]);
}

#[test]
fn rich_window_process_clears_processing_time_windows() {
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let clock = Arc::clone(&clock_calls);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        if clock.fetch_add(1, Ordering::SeqCst) < 2 {
            5
        } else {
            20
        }
    });
    let clear_events = Arc::new(Mutex::new(Vec::new()));
    let function_clear_events = Arc::clone(&clear_events);
    let processed = environment
        .from_records([StreamRecord::with_timestamp(('x', 7), 1)])
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .process_rich(move || ProcessingTimeClearingRichWindowProcess {
            clear_events: Arc::clone(&function_clear_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(*clear_events.lock().unwrap(), vec![(9, 20)]);
    assert_eq!(
        processed.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 9)]
    );
}

#[test]
fn window_process_side_outputs_keep_watermarks_before_their_first_record() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<i32>::new("late-summary");
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(100))
        .unwrap()
        .process({
            let tag = tag.clone();
            move |_, context, values| {
                let values = values.collect::<Vec<_>>();
                if values.len() > 1 {
                    context.output(&tag, values.iter().map(|(_, value)| *value).sum());
                }
                Vec::<i32>::new()
            }
        });
    let downstream = processed
        .get_side_output(&tag)
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert!(downstream.values().unwrap().is_empty());
}

#[test]
fn window_process_side_outputs_merge_with_late_data_for_the_same_tag() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<(char, i32)>::new("combined");
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 7), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&tag)
        .process({
            let tag = tag.clone();
            move |_, context, values| {
                let total = values.map(|(_, value)| *value).sum::<i32>();
                context.output(&tag, ('x', total));
                vec![total]
            }
        });
    let side = processed.get_side_output(&tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 3), 9),
            StreamRecord::with_timestamp(('x', 7), 2),
        ]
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

struct StatefulRichWindowProcess {
    calls: usize,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, (char, usize, i32, i64)>
    for StatefulRichWindowProcess
{
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("open");
        Ok(())
    }

    fn process(
        &mut self,
        key: &char,
        context: WindowProcessContext<'_, W>,
        contents: WindowContents<'_, (char, i32)>,
    ) -> Result<Vec<(char, usize, i32, i64)>, String> {
        self.calls += 1;
        self.events.lock().unwrap().push("process");
        let total = contents.map(|(_, value)| *value).sum();
        Ok(vec![(
            *key,
            self.calls,
            total,
            context.window().max_timestamp(),
        )])
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn rich_window_process_has_fresh_state_and_lifecycle_per_execution() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let function_events = Arc::clone(&events);
    let function_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FireOnElement)
        .unwrap()
        .process_rich(move || {
            function_factory_calls.fetch_add(1, Ordering::SeqCst);
            StatefulRichWindowProcess {
                calls: 0,
                events: Arc::clone(&function_events),
            }
        })
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1, 2, 9), 9),
            StreamRecord::with_timestamp(('x', 2, 5, 9), 9),
        ]
    );

    environment.execute().unwrap();
    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1, 2, 9), 9),
            StreamRecord::with_timestamp(('x', 2, 5, 9), 9),
        ]
    );
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open", "process", "process", "close", "open", "process", "process", "close",
        ]
    );
}

struct OneWindowRecordSource {
    sent: bool,
}

impl PollingSource<(char, i32)> for OneWindowRecordSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<(char, i32)>, String> {
        if self.sent {
            Ok(PollingSourcePoll::Finished)
        } else {
            self.sent = true;
            Ok(PollingSourcePoll::Event(StreamElement::Record(
                StreamRecord::with_timestamp(('x', 4), 1),
            )))
        }
    }
}

#[test]
fn rich_window_process_runs_its_lifecycle_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let function_events = Arc::clone(&events);
    let collected = environment
        .from_polling_source(|| OneWindowRecordSource { sent: false })
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FireOnElement)
        .unwrap()
        .process_rich(move || StatefulRichWindowProcess {
            calls: 0,
            events: Arc::clone(&function_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1, 4, 9), 9)]
    );
    assert_eq!(*events.lock().unwrap(), vec!["open", "process", "close"]);
}

struct FailingRichWindowProcess {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, i32> for FailingRichWindowProcess {
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("open");
        Ok(())
    }

    fn process(
        &mut self,
        _key: &char,
        _context: WindowProcessContext<'_, W>,
        _contents: WindowContents<'_, (char, i32)>,
    ) -> Result<Vec<i32>, String> {
        self.events.lock().unwrap().push("process");
        Err("rich window timer failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn rich_window_process_closes_after_a_timer_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let function_events = Arc::clone(&events);
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process_rich(move || FailingRichWindowProcess {
            events: Arc::clone(&function_events),
        });
    let process_node = processed.node_id();
    processed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == process_node && message == "rich window timer failed"
    ));
    assert_eq!(*events.lock().unwrap(), vec!["open", "process", "close"]);
}

struct FailingClearRichWindowProcess {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl<W: Window> RichWindowProcessFunction<char, (char, i32), W, i32>
    for FailingClearRichWindowProcess
{
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("open");
        Ok(())
    }

    fn process(
        &mut self,
        _key: &char,
        _context: WindowProcessContext<'_, W>,
        contents: WindowContents<'_, (char, i32)>,
    ) -> Result<Vec<i32>, String> {
        self.events.lock().unwrap().push("process");
        Ok(vec![contents.map(|(_, value)| *value).sum()])
    }

    fn clear(&mut self, _context: WindowProcessContext<'_, W>) -> Result<(), String> {
        self.events.lock().unwrap().push("clear");
        Err("rich window clear failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn rich_window_process_closes_after_clear_fails() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let function_events = Arc::clone(&events);
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .process_rich(move || FailingClearRichWindowProcess {
            events: Arc::clone(&function_events),
        });
    let process_node = processed.node_id();
    processed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == process_node && message == "rich window clear failed"
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["open", "process", "clear", "close"]
    );
}
