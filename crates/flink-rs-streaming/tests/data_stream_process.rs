// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, OutputTag, ProcessContext, ProcessFunction,
    StreamElement, StreamNodeKind, StreamRecord, TumblingEventTimeWindows, Watermark,
};
use std::sync::{Arc, Mutex};

struct TimestampSideOutput {
    side_tag: OutputTag<String>,
}

impl ProcessFunction<i32, String> for TimestampSideOutput {
    fn process_element(
        &mut self,
        value: &i32,
        context: &mut ProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.output(
            &self.side_tag,
            format!("side:{value}:{:?}", context.timestamp()),
        );
        if value % 2 == 0 {
            Ok(Vec::new())
        } else {
            Ok(vec![format!("main:{value}")])
        }
    }
}

#[test]
fn process_preserves_timestamps_and_emits_typed_side_outputs() {
    let environment = ExecutionEnvironment::new();
    let side_tag = OutputTag::<String>::new("process-events");
    let input = environment.from_records([
        StreamRecord::with_timestamp(1_i32, 10),
        StreamRecord::new(2),
        StreamRecord::with_timestamp(3_i32, 30),
    ]);
    let function_tag = side_tag.clone();
    let processed = input.process(move || TimestampSideOutput {
        side_tag: function_tag.clone(),
    });
    let process_node = processed.node_id();
    let main = processed.collect_records();
    let side = processed.get_side_output(&side_tag).collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("main:1".to_owned(), 10),
            StreamRecord::with_timestamp("main:3".to_owned(), 30),
        ]
    );
    assert_eq!(
        side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("side:1:Some(10)".to_owned(), 10),
            StreamRecord::new("side:2:None".to_owned()),
            StreamRecord::with_timestamp("side:3:Some(30)".to_owned(), 30),
        ]
    );
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == process_node)
            .unwrap()
            .kind(),
        StreamNodeKind::Process
    );
    assert_eq!(report.metrics_for(process_node).unwrap().records_in(), 3);
    assert_eq!(report.metrics_for(process_node).unwrap().records_out(), 2);
}

struct IdentityProcess;

impl ProcessFunction<(char, i32), (char, i32)> for IdentityProcess {
    fn process_element(
        &mut self,
        value: &(char, i32),
        _context: &mut ProcessContext<'_>,
    ) -> Result<Vec<(char, i32)>, String> {
        Ok(vec![*value])
    }
}

#[test]
fn process_forwards_watermarks_to_downstream_windows() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 2)),
            StreamElement::Watermark(Watermark::new(19)),
        ])
        .process(|| IdentityProcess)
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 1), 9)]
    );
}

struct FailingProcess {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl ProcessFunction<i32, ()> for FailingProcess {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn process_element(
        &mut self,
        _value: &i32,
        _context: &mut ProcessContext<'_>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("process");
        Err("process callback failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn process_closes_after_a_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let function_lifecycle = Arc::clone(&lifecycle);
    let _collected = environment
        .from_collection([1_i32])
        .process(move || FailingProcess {
            lifecycle: Arc::clone(&function_lifecycle),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(0),
            message,
            ..
        }) if operator == "Process" && message == "process callback failed"
    ));
    assert_eq!(*lifecycle.lock().unwrap(), ["open", "process", "close"]);
}
