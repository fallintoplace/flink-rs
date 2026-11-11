// SPDX-License-Identifier: MIT OR Apache-2.0
//! TPCx-IoT-style sensor records and CSV encoding.

pub(crate) const RECORD_SIZE_BYTES: usize = 1024;
pub(crate) const SENSOR_TYPE_COUNT: u64 = 200;
pub(crate) const DRIVER_COUNT: u64 = 10;
pub(crate) const QUERY_WINDOW_SIZE_MS: i64 = 5_000;
pub(crate) const RUN_DURATION_MS: i64 = QUERY_WINDOW_SIZE_MS * 2;
pub(crate) const MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS: usize =
    (SENSOR_TYPE_COUNT * DRIVER_COUNT * RUN_DURATION_MS as u64) as usize;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SensorRecord {
    pub(crate) tag_id: String,
    pub(crate) timestamp_ms: i64,
    pub(crate) value: u64,
}

impl SensorRecord {
    pub(crate) fn csv_row(&self) -> Result<String, String> {
        let tag_id = csv_field(&self.tag_id);
        let timestamp = self.timestamp_ms.to_string();
        let value = self.value.to_string();
        let prefix = format!("{tag_id},{timestamp},{value}");
        let padding_size = RECORD_SIZE_BYTES
            .checked_sub(prefix.len() + 1)
            .ok_or_else(|| "sensor fields exceed the 1 KB record size".to_owned())?;

        // The final CSV row stays exactly 1 KB, including its three delimiters.
        let row = format!("{prefix},{}", "x".repeat(padding_size));
        debug_assert_eq!(row.len(), RECORD_SIZE_BYTES);
        Ok(row)
    }
}

pub(crate) fn csv_field(value: &str) -> String {
    if value
        .bytes()
        .any(|byte| matches!(byte, b',' | b'"' | b'\r' | b'\n'))
    {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::{RECORD_SIZE_BYTES, SensorRecord, csv_field};

    #[test]
    fn csv_row_has_the_requested_size_and_four_fields() {
        let row = SensorRecord {
            tag_id: "run-123-driver-00000001-sensor-007".to_owned(),
            timestamp_ms: 1_700_000_000_000,
            value: 42_000,
        }
        .csv_row()
        .unwrap();

        assert_eq!(row.len(), RECORD_SIZE_BYTES);
        assert_eq!(row.bytes().filter(|byte| *byte == b',').count(), 3);
        assert!(row.starts_with("run-123-driver-00000001-sensor-007,1700000000000,42000,"));
    }

    #[test]
    fn csv_row_rejects_fields_that_cannot_fit() {
        let row = SensorRecord {
            tag_id: "x".repeat(RECORD_SIZE_BYTES),
            timestamp_ms: 0,
            value: 0,
        };

        assert!(row.csv_row().is_err());
    }

    #[test]
    fn csv_fields_escape_delimiters_quotes_and_newlines() {
        assert_eq!(csv_field("plain"), "plain");
        assert_eq!(csv_field("a,b"), "\"a,b\"");
        assert_eq!(csv_field("say \"hi\""), "\"say \"\"hi\"\"\"");
        assert_eq!(csv_field("line\none"), "\"line\none\"");
    }
}
