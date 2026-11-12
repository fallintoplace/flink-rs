// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, OutputTag, StreamElement, StreamRecord, TumblingEventTimeWindows,
    Watermark,
};

#[test]
fn side_output_metrics_count_selected_records_with_or_without_a_main_sink() {
    for (collect_main, on_time_record, late_count) in [
        (false, true, 3),
        (true, true, 3),
        (false, true, 0),
        (false, false, 3),
        (false, false, 0),
    ] {
        let environment = ExecutionEnvironment::new();
        let late_tag = OutputTag::<i32>::new("late");
        let mut elements = Vec::new();
        if on_time_record {
            elements.push(StreamElement::Record(StreamRecord::with_timestamp(1, 1)));
        }
        elements.push(StreamElement::Watermark(Watermark::new(9)));
        let late_values = [2, 3, 4].into_iter().take(late_count).collect::<Vec<_>>();
        elements.extend(late_values.iter().map(|value| {
            StreamElement::Record(StreamRecord::with_timestamp(*value, i64::from(*value)))
        }));
        let main = environment
            .from_elements(elements)
            .key_by(|_| ())
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .side_output_late_data(&late_tag)
            .reduce(|previous, current| previous + current);
        let main_result = collect_main.then(|| main.collect());
        let late = main.get_side_output(&late_tag);
        let late_node = late.node_id();
        let result = late.collect();

        let report = environment.execute().unwrap();

        assert_eq!(result.values().unwrap(), late_values);
        if let Some(main_result) = main_result {
            assert_eq!(main_result.values().unwrap(), vec![1]);
        }
        let metrics = report.metrics_for(late_node).unwrap();
        assert_eq!(
            metrics.records_in(),
            late_count,
            "collect_main={collect_main}"
        );
        assert_eq!(
            metrics.records_out(),
            late_count,
            "collect_main={collect_main}"
        );
    }
}
