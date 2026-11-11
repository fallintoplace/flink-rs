// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::io::Cursor;
use std::time::{SystemTime, UNIX_EPOCH};

use super::{LinearRoadRunConfig, load_legacy_accident_windows, run_file, run_reader};

#[test]
fn replays_incrementally_and_writes_all_validator_output_files() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("linearroad-{unique}"));
    fs::create_dir_all(&output_dir).unwrap();
    let segment_history_path = output_dir.join("segment-history.csv");
    fs::write(
        &segment_history_path,
        "7,1,0,0,0,60,80,9\n14,1,0,0,0,80,100,11\n",
    )
    .unwrap();
    let toll_history_path = output_dir.join("toll-history.csv");
    fs::write(&toll_history_path, "7,1,0,42\n").unwrap();
    let input = concat!(
        "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
        "2,1,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
        "3,2,7,-1,0,-1,-1,-1,-1,91,-1,-1,-1,-1,1\n",
        "4,3,7,-1,0,-1,0,-1,-1,92,0,1,0,0,-1\n",
    );
    let config = LinearRoadRunConfig {
        output_dir: output_dir.clone(),
        segment_history_path: Some(segment_history_path),
        toll_history_path: Some(toll_history_path),
        ..LinearRoadRunConfig::default()
    };
    let report = run_reader(Cursor::new(input), &config).unwrap();

    assert_eq!(report.input_records, 4);
    assert_eq!(report.toll_alerts, 1);
    assert_eq!(report.account_balances, 1);
    assert_eq!(report.daily_expenditures, 1);
    assert_eq!(report.travel_time_estimates, 1);
    assert_eq!(
        fs::read_to_string(output_dir.join("toll-alerts.csv")).unwrap(),
        "0,7,0,0,-1,0\n"
    );
    let account_balance = fs::read_to_string(output_dir.join("account-balances.csv")).unwrap();
    let columns: Vec<_> = account_balance.trim_end().split(',').collect();
    assert_eq!(&columns[0..2], &["2", "1"]);
    assert!(columns[2].parse::<u64>().is_ok());
    assert_eq!(&columns[3..], &["90", "0", "0"]);
    let daily_expenditure =
        fs::read_to_string(output_dir.join("daily-expenditures.csv")).unwrap();
    let columns: Vec<_> = daily_expenditure.trim_end().split(',').collect();
    assert_eq!(&columns[0..2], &["3", "2"]);
    assert!(columns[2].parse::<u64>().is_ok());
    assert_eq!(&columns[3..], &["91", "42"]);
    let travel_time = fs::read_to_string(output_dir.join("travel-time-estimates.csv")).unwrap();
    let columns: Vec<_> = travel_time.trim_end().split(',').collect();
    assert_eq!(&columns[0..2], &["4", "92"]);
    assert!((columns[2].parse::<f64>().unwrap() - 3_600.0 / 70.0).abs() < 0.0001);
    assert_eq!(columns[3], "10");
    fs::remove_dir_all(output_dir).unwrap();
}

#[test]
fn legacy_validator_mode_uses_the_precomputed_stop_window_for_reader_input() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("linearroad-legacy-{unique}"));
    let config = LinearRoadRunConfig {
        output_dir: output_dir.clone(),
        legacy_validator_compat: true,
        ..LinearRoadRunConfig::default()
    };
    let input = concat!(
        "0,0,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,0,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,120,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,120,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,120,3,45,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
    );

    let report = run_reader(Cursor::new(input), &config).unwrap();

    assert_eq!(report.input_records, 5);
    assert_eq!(report.accident_alerts, 1);
    assert_eq!(
        fs::read_to_string(output_dir.join("accident-alerts.csv")).unwrap(),
        "1,120,0,3,5\n"
    );
    assert!(fs::read_dir(&output_dir).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".linearroad-input-")
    }));
    fs::remove_dir_all(output_dir).unwrap();
}

#[test]
fn legacy_accident_prepass_merges_position_groups_and_requires_valid_stop_pairs() {
    let input = concat!(
        "0,0,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,0,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,120,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,120,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,900,3,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,900,4,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,1020,3,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,1020,4,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
        "0,1500,5,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
        "0,1531,6,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
        "0,1620,5,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
        "0,1651,6,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
        "0,1800,7,0,0,1,0,7,36960,-1,-1,-1,-1,-1,-1\n",
        "0,1920,7,0,0,1,0,7,36960,-1,-1,-1,-1,-1,-1\n",
    );
    let windows = load_legacy_accident_windows(Cursor::new(input), None).unwrap();

    assert!(windows.is_active(0, 5, 2));
    assert!(windows.is_active(0, 5, 10));
    assert!(windows.is_active(0, 5, 18));
    assert!(!windows.is_active(0, 5, 19));
    assert!(!windows.is_active(0, 6, 40));
    assert!(!windows.is_active(0, 7, 40));
}

#[test]
fn legacy_validator_prepass_keeps_pacing_relative_to_the_stream_start() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("linearroad-legacy-paced-{unique}"));
    fs::create_dir_all(&output_dir).unwrap();
    let input_path = output_dir.join("input.csv");
    fs::write(
        &input_path,
        concat!(
            "0,0,1,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
            "0,1,1,55,0,1,0,2,11000,-1,-1,-1,-1,-1,-1\n",
        ),
    )
    .unwrap();
    let config = LinearRoadRunConfig {
        input_path,
        output_dir: output_dir.clone(),
        use_local_runtime: true,
        pace_input: true,
        legacy_validator_compat: true,
        ..LinearRoadRunConfig::default()
    };

    let report = run_file(&config).unwrap();

    assert_eq!(report.input_records, 2);
    assert!(report.elapsed >= std::time::Duration::from_millis(950));
    fs::remove_dir_all(output_dir).unwrap();
}

#[test]
fn bounded_replay_stops_after_the_requested_number_of_input_rows() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("linearroad-limit-{unique}"));
    let config = LinearRoadRunConfig {
        output_dir: output_dir.clone(),
        max_records: Some(1),
        ..LinearRoadRunConfig::default()
    };
    let report = run_reader(
        Cursor::new(concat!(
            "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
            "2,1,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
        )),
        &config,
    )
    .unwrap();

    assert_eq!(report.input_records, 1);
    assert_eq!(report.account_balances, 0);
    fs::remove_dir_all(output_dir).unwrap();
}

#[test]
fn local_data_stream_executor_runs_a_bounded_linear_road_job() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let output_dir = std::env::temp_dir().join(format!("linearroad-runtime-{unique}"));
    fs::create_dir_all(&output_dir).unwrap();
    let input_path = output_dir.join("input.csv");
    fs::write(
        &input_path,
        concat!(
            "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
            "2,0,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
        ),
    )
    .unwrap();
    let config = LinearRoadRunConfig {
        input_path,
        output_dir: output_dir.clone(),
        use_local_runtime: true,
        pace_input: true,
        ..LinearRoadRunConfig::default()
    };
    let report = run_file(&config).unwrap();

    assert_eq!(report.input_records, 2);
    assert_eq!(report.toll_alerts, 1);
    assert_eq!(report.account_balances, 1);
    let account_balance = fs::read_to_string(output_dir.join("account-balances.csv")).unwrap();
    let columns: Vec<_> = account_balance.trim_end().split(',').collect();
    assert_eq!(&columns[0..2], &["2", "0"]);
    assert!(columns[2].parse::<u64>().is_ok());
    assert_eq!(&columns[3..], &["90", "0", "0"]);
    fs::remove_dir_all(output_dir).unwrap();
}
