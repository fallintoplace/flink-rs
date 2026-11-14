// SPDX-License-Identifier: MIT OR Apache-2.0
//! Versioned serialization for stream elements.

use std::fmt;
use std::marker::PhantomData;

use crate::stream::{
    LatencyMarker, RecordAttributes, StreamElement, StreamRecord, Watermark, WatermarkStatus,
};

const FRAME_VERSION: u8 = 1;
const RECORD_TAG: u8 = 0;
const LATENCY_MARKER_TAG: u8 = 1;
const RECORD_ATTRIBUTES_TAG: u8 = 2;
const WATERMARK_TAG: u8 = 3;
const WATERMARK_STATUS_TAG: u8 = 4;

/// Encodes and decodes user values carried by a [`StreamElement`].
///
/// Implementations choose the value representation. The surrounding stream
/// element frame stores timestamps and control events separately.
pub trait ValueSerializer<T> {
    /// The error returned when a value cannot be encoded or decoded.
    type Error: fmt::Display;

    /// Encodes one value by appending its bytes to `output`.
    fn serialize(&self, value: &T, output: &mut Vec<u8>) -> Result<(), Self::Error>;

    /// Decodes one value from its complete byte representation.
    fn deserialize(&self, bytes: &[u8]) -> Result<T, Self::Error>;
}

/// Serializes typed records and control events into versioned flink-rs frames.
///
/// Each frame starts with a version byte and an event tag. Integer fields use
/// little-endian encoding. Record values are encoded by `value_serializer` and
/// follow a length prefix. This is a flink-rs format and is not wire-compatible
/// with Apache Flink's Java network protocol.
pub struct StreamElementSerializer<T, S> {
    value_serializer: S,
    value_type: PhantomData<fn(T)>,
}

impl<T, S> StreamElementSerializer<T, S> {
    /// Creates a stream element serializer with the supplied value serializer.
    pub const fn new(value_serializer: S) -> Self {
        Self {
            value_serializer,
            value_type: PhantomData,
        }
    }

    /// Returns the value serializer used for record payloads.
    pub const fn value_serializer(&self) -> &S {
        &self.value_serializer
    }
}

impl<T, S> StreamElementSerializer<T, S>
where
    S: ValueSerializer<T>,
{
    /// Serializes one record or control event into a complete frame.
    pub fn serialize(
        &self,
        element: &StreamElement<T>,
    ) -> Result<Vec<u8>, StreamElementSerializationError> {
        let mut frame = Vec::new();
        self.serialize_into(element, &mut frame)?;
        Ok(frame)
    }

    /// Appends one complete record or control event frame to `output`.
    ///
    /// If serialization fails, `output` is left unchanged.
    pub fn serialize_into(
        &self,
        element: &StreamElement<T>,
        output: &mut Vec<u8>,
    ) -> Result<(), StreamElementSerializationError> {
        let original_length = output.len();
        let result = (|| {
            output.push(FRAME_VERSION);

            match element {
                StreamElement::Record(record) => {
                    output.push(RECORD_TAG);
                    match record.timestamp() {
                        None => output.push(0),
                        Some(timestamp) => {
                            output.push(1);
                            output.extend_from_slice(&timestamp.to_le_bytes());
                        }
                    }

                    let length_offset = output.len();
                    output.extend_from_slice(&[0; 8]);
                    let value_offset = output.len();
                    self.value_serializer
                        .serialize(record.value(), output)
                        .map_err(|error| {
                            StreamElementSerializationError::Value(error.to_string())
                        })?;
                    let length = u64::try_from(output.len() - value_offset)
                        .map_err(|_| StreamElementSerializationError::LengthOverflow)?;
                    output[length_offset..value_offset].copy_from_slice(&length.to_le_bytes());
                }
                StreamElement::LatencyMarker(marker) => {
                    output.push(LATENCY_MARKER_TAG);
                    output.extend_from_slice(&marker.marked_time().to_le_bytes());
                    output.extend_from_slice(&marker.operator_id().to_le_bytes());
                    output.extend_from_slice(&marker.subtask_index().to_le_bytes());
                }
                StreamElement::RecordAttributes(attributes) => {
                    output.push(RECORD_ATTRIBUTES_TAG);
                    output.push(u8::from(attributes.is_backlog()));
                }
                StreamElement::Watermark(watermark) => {
                    output.push(WATERMARK_TAG);
                    output.extend_from_slice(&watermark.timestamp().to_le_bytes());
                }
                StreamElement::WatermarkStatus(status) => {
                    output.push(WATERMARK_STATUS_TAG);
                    output.push(match status {
                        WatermarkStatus::Active => 0,
                        WatermarkStatus::Idle => 1,
                    });
                }
            }
            Ok(())
        })();

        if result.is_err() {
            output.truncate(original_length);
        }

        result
    }

    /// Deserializes one complete stream element frame.
    pub fn deserialize(
        &self,
        frame: &[u8],
    ) -> Result<StreamElement<T>, StreamElementSerializationError> {
        let mut reader = FrameReader::new(frame);
        let version = reader.read_u8()?;
        if version != FRAME_VERSION {
            return Err(StreamElementSerializationError::UnsupportedVersion { version });
        }

        let tag = reader.read_u8()?;
        let element = match tag {
            RECORD_TAG => {
                let timestamp = match reader.read_u8()? {
                    0 => None,
                    1 => Some(reader.read_i64()?),
                    value => {
                        return Err(StreamElementSerializationError::InvalidFieldValue {
                            field: "record timestamp tag",
                            value,
                        });
                    }
                };
                let length = reader.read_u64()?;
                let length = usize::try_from(length)
                    .map_err(|_| StreamElementSerializationError::LengthOverflow)?;
                let value_bytes = reader.read_exact(length)?;
                let value = self
                    .value_serializer
                    .deserialize(value_bytes)
                    .map_err(|error| StreamElementSerializationError::Value(error.to_string()))?;
                let record = match timestamp {
                    Some(timestamp) => StreamRecord::with_timestamp(value, timestamp),
                    None => StreamRecord::new(value),
                };
                StreamElement::Record(record)
            }
            LATENCY_MARKER_TAG => StreamElement::LatencyMarker(LatencyMarker::new(
                reader.read_i64()?,
                reader.read_u128()?,
                reader.read_u32()?,
            )),
            RECORD_ATTRIBUTES_TAG => {
                let value = reader.read_u8()?;
                let is_backlog = match value {
                    0 => false,
                    1 => true,
                    value => {
                        return Err(StreamElementSerializationError::InvalidFieldValue {
                            field: "record attributes",
                            value,
                        });
                    }
                };
                StreamElement::RecordAttributes(RecordAttributes::new(is_backlog))
            }
            WATERMARK_TAG => StreamElement::Watermark(Watermark::new(reader.read_i64()?)),
            WATERMARK_STATUS_TAG => {
                let value = reader.read_u8()?;
                let status = match value {
                    0 => WatermarkStatus::Active,
                    1 => WatermarkStatus::Idle,
                    value => {
                        return Err(StreamElementSerializationError::InvalidFieldValue {
                            field: "watermark status",
                            value,
                        });
                    }
                };
                StreamElement::WatermarkStatus(status)
            }
            tag => return Err(StreamElementSerializationError::InvalidEventTag { tag }),
        };

        reader.finish()?;
        Ok(element)
    }
}

/// An error encountered while encoding or decoding a stream element frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StreamElementSerializationError {
    /// The value serializer failed.
    Value(String),
    /// The frame version is not supported.
    UnsupportedVersion {
        /// The version stored in the frame.
        version: u8,
    },
    /// The frame has an unknown stream event tag.
    InvalidEventTag {
        /// The event tag stored in the frame.
        tag: u8,
    },
    /// A field contains an unknown discriminant.
    InvalidFieldValue {
        /// The field containing the invalid value.
        field: &'static str,
        /// The invalid byte value.
        value: u8,
    },
    /// A frame ended before all fields were available.
    TruncatedFrame,
    /// A frame has bytes after the encoded event.
    TrailingBytes {
        /// The number of unused bytes at the end of the frame.
        count: usize,
    },
    /// A frame length does not fit in the address space.
    LengthOverflow,
}

impl fmt::Display for StreamElementSerializationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(message) => {
                write!(formatter, "stream value serialization failed: {message}")
            }
            Self::UnsupportedVersion { version } => {
                write!(
                    formatter,
                    "unsupported stream element frame version {version}"
                )
            }
            Self::InvalidEventTag { tag } => {
                write!(formatter, "invalid stream element event tag {tag}")
            }
            Self::InvalidFieldValue { field, value } => {
                write!(formatter, "invalid {field} value {value}")
            }
            Self::TruncatedFrame => formatter.write_str("truncated stream element frame"),
            Self::TrailingBytes { count } => {
                write!(formatter, "stream element frame has {count} trailing bytes")
            }
            Self::LengthOverflow => {
                formatter.write_str("stream element value length exceeds the address space")
            }
        }
    }
}

impl std::error::Error for StreamElementSerializationError {}

struct FrameReader<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> FrameReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, StreamElementSerializationError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32, StreamElementSerializationError> {
        Ok(u32::from_le_bytes(
            self.read_exact(4)?.try_into().expect("four bytes"),
        ))
    }

    fn read_i64(&mut self) -> Result<i64, StreamElementSerializationError> {
        Ok(i64::from_le_bytes(
            self.read_exact(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn read_u64(&mut self) -> Result<u64, StreamElementSerializationError> {
        Ok(u64::from_le_bytes(
            self.read_exact(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn read_u128(&mut self) -> Result<u128, StreamElementSerializationError> {
        Ok(u128::from_le_bytes(
            self.read_exact(16)?.try_into().expect("sixteen bytes"),
        ))
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], StreamElementSerializationError> {
        let end = self
            .cursor
            .checked_add(length)
            .ok_or(StreamElementSerializationError::TruncatedFrame)?;
        let bytes = self
            .bytes
            .get(self.cursor..end)
            .ok_or(StreamElementSerializationError::TruncatedFrame)?;
        self.cursor = end;
        Ok(bytes)
    }

    fn finish(self) -> Result<(), StreamElementSerializationError> {
        let count = self.bytes.len() - self.cursor;
        if count == 0 {
            Ok(())
        } else {
            Err(StreamElementSerializationError::TrailingBytes { count })
        }
    }
}
