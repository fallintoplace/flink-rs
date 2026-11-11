// SPDX-License-Identifier: MIT OR Apache-2.0
use std::io::Cursor;

use super::{HistoryLoadError, SegmentHistoryStore, TollHistoryStore};

#[test]
fn loads_unsorted_toll_history_and_finds_exact_keys() {
    let rows = "2,69,1,42\n1,1,0,8\n2,69,0,17\n";
    let history = TollHistoryStore::from_reader(Cursor::new(rows)).unwrap();

    assert_eq!(history.len(), 3);
    assert_eq!(history.toll_for(1, 1, 0), Some(8));
    assert_eq!(history.toll_for(2, 69, 0), Some(17));
    assert_eq!(history.toll_for(2, 69, 1), Some(42));
    assert_eq!(history.toll_for(2, 68, 1), None);
    assert_eq!(history.toll_for(-1, 69, 1), None);
}

#[test]
fn rejects_duplicate_toll_history_keys() {
    let error = TollHistoryStore::from_reader(Cursor::new("4,3,1,5\n4,3,1,6\n")).unwrap_err();
    assert!(matches!(
        error,
        HistoryLoadError::InvalidRow {
            line_number: None,
            ..
        }
    ));
}

#[test]
fn rejects_malformed_and_out_of_range_toll_history_rows() {
    let malformed = TollHistoryStore::from_reader(Cursor::new("1,2,3\n")).unwrap_err();
    assert!(matches!(
        malformed,
        HistoryLoadError::InvalidRow {
            line_number: Some(1),
            ..
        }
    ));
    let invalid_day = TollHistoryStore::from_reader(Cursor::new("1,70,3,4\n")).unwrap_err();
    assert!(invalid_day.to_string().contains("field Day value 70"));
}

#[test]
fn loads_and_looks_up_segment_history_by_all_key_columns() {
    let rows = concat!(
        "69,1440,1,1,99,40,51,2\n",
        "1,1,0,0,0,99,149,19602\n",
        "1,1,0,1,0,38,60,200\n",
    );
    let history = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();

    assert_eq!(history.len(), 3);
    assert_eq!(
        history.stats_for(1, 1, 0, 0, 0),
        Some(super::HistoricalSegmentStats {
            lav: 99,
            vehicle_count: 149,
            toll: 19_602,
        })
    );
    assert_eq!(
        history.stats_for(69, 1440, 1, 1, 99),
        Some(super::HistoricalSegmentStats {
            lav: 40,
            vehicle_count: 51,
            toll: 2,
        })
    );
    assert_eq!(history.stats_for(70, 1, 0, 0, 0), None);
    assert_eq!(history.stats_for(1, 1, 0, 0, 1), None);
}

#[test]
fn rejects_duplicate_segment_history_keys_and_bad_domains() {
    let duplicate =
        SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,1,2,3\n1,1,0,0,0,4,5,6\n"))
            .unwrap_err();
    assert!(duplicate.to_string().contains("duplicate"));

    let invalid_lav =
        SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,101,2,3\n")).unwrap_err();
    assert!(invalid_lav.to_string().contains("field Lav value 101"));
}

#[test]
fn uses_direct_indices_for_complete_history_and_binary_search_for_sparse_history() {
    let rows =
        SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,1,2,3\n1,1,0,0,1,4,5,6\n"))
            .unwrap();
    let stored = rows.rows_by_expressway.get(&0).unwrap();

    assert_eq!(super::history_row_index(stored, 0, true), Some(0));
    assert_eq!(super::history_row_index(stored, 1, true), Some(1));
    assert_eq!(super::history_row_index(stored, 1, false), Some(1));
    assert_eq!(super::history_row_index(stored, 2, true), None);
}

#[test]
fn averages_all_matching_weekdays_for_the_requested_minute() {
    let rows = concat!(
        "7,12,0,0,4,60,80,20\n",
        "14,12,0,0,4,40,100,40\n",
        "8,12,0,0,4,99,999,99\n",
    );
    let history = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();

    assert_eq!(
        history.average_stats_for_weekday(0, 0, 12, 0, 0, 4),
        Some(super::HistoricalSegmentStats {
            lav: 50,
            vehicle_count: 90,
            toll: 30,
        })
    );
    assert_eq!(history.average_stats_for_weekday(0, 1, 12, 0, 0, 4), None);
}
