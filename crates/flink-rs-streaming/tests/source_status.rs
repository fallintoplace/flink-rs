// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, LatencyMarker, OutputTag, PollingSource, PollingSourcePoll,
    RecordAttributes, RichSourceFunction, SourceContext, StreamElement, StreamRecord,
    TumblingEventTimeWindows, Watermark, WatermarkStatus,
};

struct ElementsSource {
    elements: Vec<StreamElement<i32>>,
}

impl RichSourceFunction<i32> for ElementsSource {
    fn run(&mut self, context: &mut SourceContext<i32>) -> Result<(), String> {
        for element in &self.elements {
            context.collect_element(element.clone());
        }
        Ok(())
    }
}

struct ElementsPollingSource {
    elements: VecDeque<StreamElement<i32>>,
}

impl PollingSource<i32> for ElementsPollingSource {
    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<i32>, String> {
        Ok(self
            .elements
            .pop_front()
            .map_or(PollingSourcePoll::Finished, PollingSourcePoll::Event))
    }
}

#[test]
fn records_reactivate_sources_before_subsequent_watermarks() {
    for source_kind in ["elements", "rich", "subpartition", "polling"] {
        let environment = ExecutionEnvironment::new();
        let mut elements = vec![
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::LatencyMarker(LatencyMarker::new(10, 20, 0)),
            StreamElement::RecordAttributes(RecordAttributes::new(true)),
            StreamElement::Record(StreamRecord::with_timestamp(2, 2)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(100, 3)),
        ];
        // Bounded sources ignore watermarks while idle; polling watermarks resume activity.
        if source_kind != "polling" {
            elements.insert(4, StreamElement::Watermark(Watermark::new(9)));
        }
        let source = match source_kind {
            "elements" => environment.from_elements(elements),
            "rich" => environment.from_rich_bounded_source(move || ElementsSource {
                elements: elements.clone(),
            }),
            "subpartition" => environment
                .from_subpartitioned_elements(
                    vec![7],
                    elements.into_iter().map(|element| (7, element)),
                )
                .unwrap(),
            "polling" => environment.from_polling_source(move || ElementsPollingSource {
                elements: elements.clone().into(),
            }),
            _ => unreachable!(),
        };
        let late_tag = OutputTag::<i32>::new("late");
        let window = source
            .key_by(|_| ())
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .side_output_late_data(&late_tag)
            .reduce(|previous, current| previous + current);
        let result = window.collect_records();
        let late = window.get_side_output(&late_tag).collect_records();

        environment.execute().unwrap();

        assert_eq!(
            result.values().unwrap(),
            vec![StreamRecord::with_timestamp(3, 9)],
            "{source_kind}"
        );
        assert_eq!(
            late.values().unwrap(),
            vec![StreamRecord::with_timestamp(100, 3)],
            "{source_kind}"
        );
    }
}

#[test]
fn bounded_source_reactivation_keeps_watermarks_in_a_linear_pipeline() {
    let environment = ExecutionEnvironment::new();
    let window = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::Record(StreamRecord::with_timestamp(2, 2)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(100, 3)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| previous + current);
    let window_node = window.node_id();
    let result = window.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(3, 9)]
    );
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        1
    );
}
