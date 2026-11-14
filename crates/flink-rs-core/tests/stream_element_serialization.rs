use flink_rs_core::{
    LatencyMarker, RecordAttributes, StreamElement, StreamElementSerializationError,
    StreamElementSerializer, StreamRecord, ValueSerializer, Watermark, WatermarkStatus,
};

#[derive(Clone, Copy)]
struct StringSerializer;

impl ValueSerializer<String> for StringSerializer {
    type Error = String;

    fn serialize(&self, value: &String, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        output.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<String, Self::Error> {
        String::from_utf8(bytes.to_vec()).map_err(|error| error.to_string())
    }
}

fn serializer() -> StreamElementSerializer<String, StringSerializer> {
    StreamElementSerializer::new(StringSerializer)
}

fn round_trip(element: StreamElement<String>) {
    let serializer = serializer();
    let frame = serializer.serialize(&element).unwrap();
    assert_eq!(frame.first(), Some(&1));
    assert_eq!(serializer.deserialize(&frame).unwrap(), element);
}

#[test]
fn round_trips_records_with_missing_and_signed_timestamps() {
    round_trip(StreamElement::Record(StreamRecord::new(
        "without time".to_owned(),
    )));
    round_trip(StreamElement::Record(StreamRecord::with_timestamp(
        "negative time".to_owned(),
        i64::MIN,
    )));
    round_trip(StreamElement::Record(StreamRecord::with_timestamp(
        String::new(),
        i64::MAX,
    )));
}

#[test]
fn round_trips_every_control_event_and_boundary_values() {
    for element in [
        StreamElement::LatencyMarker(LatencyMarker::new(i64::MIN, u128::MAX, u32::MAX)),
        StreamElement::RecordAttributes(RecordAttributes::new(false)),
        StreamElement::RecordAttributes(RecordAttributes::new(true)),
        StreamElement::Watermark(Watermark::MIN),
        StreamElement::Watermark(Watermark::MAX),
        StreamElement::WatermarkStatus(WatermarkStatus::Active),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ] {
        round_trip(element);
    }
}

#[test]
fn keeps_event_tags_and_numeric_fields_in_the_versioned_layout() {
    let serializer = serializer();
    let encoded = serializer
        .serialize(&StreamElement::Record(StreamRecord::with_timestamp(
            "abc".to_owned(),
            7,
        )))
        .unwrap();
    let mut expected_record = vec![1, 0, 1];
    expected_record.extend_from_slice(&7_i64.to_le_bytes());
    expected_record.extend_from_slice(&3_u64.to_le_bytes());
    expected_record.extend_from_slice(b"abc");
    assert_eq!(encoded, expected_record);

    let encoded = serializer
        .serialize(&StreamElement::Watermark(Watermark::new(42)))
        .unwrap();
    let mut expected_watermark = vec![1, 3];
    expected_watermark.extend_from_slice(&42_i64.to_le_bytes());
    assert_eq!(encoded, expected_watermark);

    for (element, expected_tag) in [
        (StreamElement::LatencyMarker(LatencyMarker::new(0, 0, 0)), 1),
        (
            StreamElement::RecordAttributes(RecordAttributes::new(false)),
            2,
        ),
        (StreamElement::WatermarkStatus(WatermarkStatus::Active), 4),
    ] {
        let encoded = serializer.serialize(&element).unwrap();
        assert_eq!(&encoded[..2], &[1, expected_tag]);
    }
}

#[test]
fn serialize_into_appends_each_event_without_changing_the_existing_prefix() {
    let serializer = serializer();
    let prefix = b"existing bytes";
    for element in [
        StreamElement::Record(StreamRecord::with_timestamp("value".to_owned(), -7)),
        StreamElement::LatencyMarker(LatencyMarker::new(1, 2, 3)),
        StreamElement::RecordAttributes(RecordAttributes::new(true)),
        StreamElement::Watermark(Watermark::new(42)),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ] {
        let expected = serializer.serialize(&element).unwrap();
        let mut output = prefix.to_vec();
        serializer.serialize_into(&element, &mut output).unwrap();

        assert_eq!(&output[..prefix.len()], prefix);
        assert_eq!(&output[prefix.len()..], expected);
        assert_eq!(serializer.deserialize(&output[prefix.len()..]), Ok(element));
    }
}

#[test]
fn rejects_unknown_versions_and_event_tags() {
    let serializer = serializer();
    assert_eq!(
        serializer.deserialize(&[2, 0]),
        Err(StreamElementSerializationError::UnsupportedVersion { version: 2 })
    );
    assert_eq!(
        serializer.deserialize(&[1, 255]),
        Err(StreamElementSerializationError::InvalidEventTag { tag: 255 })
    );
}

#[test]
fn rejects_truncated_frames_for_each_event_shape() {
    let serializer = serializer();
    for frame in [
        &[][..],
        &[1][..],
        &[1, 0][..],
        &[1, 0, 1][..],
        &[1, 0, 0][..],
        &[1, 1][..],
        &[1, 2][..],
        &[1, 3][..],
        &[1, 4][..],
    ] {
        assert_eq!(
            serializer.deserialize(frame),
            Err(StreamElementSerializationError::TruncatedFrame),
            "frame {frame:?}"
        );
    }
}

#[test]
fn rejects_invalid_record_and_control_discriminants() {
    let serializer = serializer();
    assert_eq!(
        serializer.deserialize(&[1, 0, 2]),
        Err(StreamElementSerializationError::InvalidFieldValue {
            field: "record timestamp tag",
            value: 2,
        })
    );
    assert_eq!(
        serializer.deserialize(&[1, 2, 2]),
        Err(StreamElementSerializationError::InvalidFieldValue {
            field: "record attributes",
            value: 2,
        })
    );
    assert_eq!(
        serializer.deserialize(&[1, 4, 2]),
        Err(StreamElementSerializationError::InvalidFieldValue {
            field: "watermark status",
            value: 2,
        })
    );
}

#[test]
fn rejects_incomplete_value_lengths_and_trailing_bytes() {
    let serializer = serializer();
    assert_eq!(
        serializer.deserialize(&[1, 0, 0, 1]),
        Err(StreamElementSerializationError::TruncatedFrame)
    );

    let mut truncated_payload = vec![1, 0, 0];
    truncated_payload.extend_from_slice(&4_u64.to_le_bytes());
    truncated_payload.extend_from_slice(b"xy");
    assert_eq!(
        serializer.deserialize(&truncated_payload),
        Err(StreamElementSerializationError::TruncatedFrame)
    );

    let mut trailing_bytes = vec![1, 3];
    trailing_bytes.extend_from_slice(&42_i64.to_le_bytes());
    trailing_bytes.push(99);
    assert_eq!(
        serializer.deserialize(&trailing_bytes),
        Err(StreamElementSerializationError::TrailingBytes { count: 1 })
    );
}

#[test]
fn reports_value_serializer_errors_during_encoding_and_decoding() {
    struct FailingSerializer;

    impl ValueSerializer<String> for FailingSerializer {
        type Error = &'static str;

        fn serialize(&self, _value: &String, output: &mut Vec<u8>) -> Result<(), Self::Error> {
            output.extend_from_slice(b"partial value");
            Err("encode failed")
        }

        fn deserialize(&self, _bytes: &[u8]) -> Result<String, Self::Error> {
            Err("decode failed")
        }
    }

    let serializer = StreamElementSerializer::new(FailingSerializer);
    let mut output = b"existing bytes".to_vec();
    assert_eq!(
        serializer.serialize_into(
            &StreamElement::Record(StreamRecord::new("value".to_owned())),
            &mut output
        ),
        Err(StreamElementSerializationError::Value(
            "encode failed".to_owned()
        ))
    );
    assert_eq!(output, b"existing bytes");

    assert_eq!(
        serializer.serialize(&StreamElement::Record(StreamRecord::new(
            "value".to_owned()
        ))),
        Err(StreamElementSerializationError::Value(
            "encode failed".to_owned()
        ))
    );

    let mut frame = vec![1, 0, 0];
    frame.extend_from_slice(&3_u64.to_le_bytes());
    frame.extend_from_slice(b"abc");
    assert_eq!(
        serializer.deserialize(&frame),
        Err(StreamElementSerializationError::Value(
            "decode failed".to_owned()
        ))
    );
}

#[test]
fn rejects_invalid_encoded_string_bytes() {
    let serializer = serializer();
    let mut frame = vec![1, 0, 0];
    frame.extend_from_slice(&1_u64.to_le_bytes());
    frame.push(0xff);
    assert!(matches!(
        serializer.deserialize(&frame),
        Err(StreamElementSerializationError::Value(_))
    ));
}
