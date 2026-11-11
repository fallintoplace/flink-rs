// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stateful Linear Road query processing over the official input records.

use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::fmt;
use std::time::Instant;

use crate::OutputRecord;
use crate::{
    AccountBalanceRequest, DailyExpenditureRequest, InputRecord, PositionReport,
    SegmentHistoryStore, TollHistoryStore, TravelTimeRequest,
};

const SECONDS_PER_MINUTE: i64 = 60;
const LAV_MINUTES: i64 = 5;
const MAX_FREE_FLOW_VEHICLES: i64 = 50;
const MIN_FREE_FLOW_LAV: i64 = 40;
const ACCIDENT_REPORT_INTERVAL: i64 = 30;
const ACCIDENT_DETECTION_SECONDS: i64 = 90;
pub(crate) const LEGACY_VALIDATOR_STOP_DURATION: i64 = 120;

/// Stateful processor for all five numbered Linear Road input record types.
///
/// Feed records must be ordered by their simulation timestamp. The official
/// feed is ordered this way, and the processor reports a clear error if a
/// caller supplies a timestamp that moves backwards.
pub struct LinearRoadProcessor {
    segment_history: SegmentHistoryStore,
    toll_history: TollHistoryStore,
    start_day_of_week: i64,
    zero_based_travel_time: bool,
    run_started: Instant,
    last_time: Option<i64>,
    legacy_validator_compat: bool,
    legacy_accident_windows: LegacyAccidentWindows,
    current_minute: Option<i64>,
    current_segment_speeds: HashMap<SegmentKey, HashMap<i64, SpeedAccumulator>>,
    completed_minutes: VecDeque<MinuteSummary>,
    vehicles: HashMap<i64, VehicleState>,
    finances: HashMap<i64, VehicleFinances>,
    stopped: HashMap<StopKey, StopGroup>,
    active_accidents: HashMap<SegmentKey, HashMap<StopKey, ActiveAccident>>,
    active_accidents_by_vehicle: HashMap<i64, HashSet<StopKey>>,
}

impl Default for LinearRoadProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl LinearRoadProcessor {
    /// Creates a processor without preloaded history relations.
    ///
    /// Historical queries without a matching row return zero. Travel-time
    /// queries without history rows return estimates from the segments that do
    /// have a row, so production runs should use [`Self::with_history`].
    pub fn new() -> Self {
        Self::with_history(
            SegmentHistoryStore::default(),
            TollHistoryStore::default(),
            0,
        )
        .expect("Sunday is a valid start day")
    }

    /// Creates a processor with official history data.
    ///
    /// `start_day_of_week` uses zero-based weekday numbering (Sunday is 0).
    /// Official sample travel-time rows use zero-based day and minute fields;
    /// ambiguous values follow that convention by default.
    pub fn with_history(
        segment_history: SegmentHistoryStore,
        toll_history: TollHistoryStore,
        start_day_of_week: i64,
    ) -> Result<Self, ProcessError> {
        if !(0..=6).contains(&start_day_of_week) {
            return Err(ProcessError::InvalidStartDayOfWeek(start_day_of_week));
        }
        Ok(Self {
            segment_history,
            toll_history,
            start_day_of_week,
            run_started: Instant::now(),
            zero_based_travel_time: true,
            last_time: None,
            legacy_validator_compat: false,
            legacy_accident_windows: LegacyAccidentWindows::default(),
            current_minute: None,
            current_segment_speeds: HashMap::new(),
            completed_minutes: VecDeque::new(),
            vehicles: HashMap::new(),
            finances: HashMap::new(),
            stopped: HashMap::new(),
            active_accidents: HashMap::new(),
            active_accidents_by_vehicle: HashMap::new(),
        })
    }

    /// Selects the day/minute numbering used by ambiguous travel-time rows.
    ///
    /// Values 0 and 1440 identify their convention without this setting. For
    /// rows whose fields fit both conventions, the official sample defaults
    /// to zero-based numbering.
    pub fn set_zero_based_travel_time(&mut self, zero_based: bool) {
        self.zero_based_travel_time = zero_based;
    }

    pub(crate) fn set_legacy_validator_accident_windows(&mut self, windows: LegacyAccidentWindows) {
        self.legacy_validator_compat = true;
        self.legacy_accident_windows = windows;
    }

    /// Processes one input record and returns all result rows it produces.
    pub fn process(&mut self, record: InputRecord) -> Result<Vec<OutputRecord>, ProcessError> {
        self.process_at(record, self.run_started.elapsed().as_secs() as i64)
    }

    /// Processes one record with an explicit wall-clock emission timestamp.
    ///
    /// This entry point is useful for deterministic replay and tests. Normal
    /// streaming jobs should use [`Self::process`] to timestamp outputs when
    /// the processor produces them.
    pub fn process_at(
        &mut self,
        record: InputRecord,
        emit_time: i64,
    ) -> Result<Vec<OutputRecord>, ProcessError> {
        let time = record_time(&record);
        self.advance_time(time)?;

        match record {
            InputRecord::Position(report) => self.process_position(report, emit_time),
            InputRecord::AccountBalance(request) => {
                Ok(vec![self.account_balance(request, emit_time)])
            }
            InputRecord::DailyExpenditure(request) => {
                Ok(vec![self.daily_expenditure(request, emit_time)])
            }
            InputRecord::TravelTime(request) => Ok(vec![self.travel_time(request)?]),
        }
    }

    /// Returns the last simulation timestamp accepted by this processor.
    pub fn last_time(&self) -> Option<i64> {
        self.last_time
    }

    fn advance_time(&mut self, time: i64) -> Result<(), ProcessError> {
        if let Some(previous) = self.last_time {
            if time < previous {
                return Err(ProcessError::TimeWentBackwards {
                    previous,
                    current: time,
                });
            }
        }

        let minute = time / SECONDS_PER_MINUTE;
        if self.current_minute != Some(minute) {
            if self.current_minute.is_some() {
                self.finish_current_minute();
            }
            self.current_minute = Some(minute);
            let oldest_minute = minute - LAV_MINUTES;
            self.completed_minutes
                .retain(|summary| summary.minute >= oldest_minute);
        }
        self.last_time = Some(time);
        Ok(())
    }

    fn finish_current_minute(&mut self) {
        let Some(minute) = self.current_minute else {
            return;
        };
        let mut summary = HashMap::with_capacity(self.current_segment_speeds.len());
        for (segment, speeds) in self.current_segment_speeds.drain() {
            let mut vehicle_speed_sum = 0.0;
            for speed in speeds.values() {
                vehicle_speed_sum += speed.speed_sum as f64 / f64::from(speed.observations);
            }
            if !speeds.is_empty() {
                summary.insert(
                    segment,
                    MinuteSegmentStats {
                        average_speed: vehicle_speed_sum / speeds.len() as f64,
                        vehicle_count: speeds.len() as i64,
                    },
                );
            }
        }
        self.completed_minutes.push_back(MinuteSummary {
            minute,
            segments: summary,
        });
    }

    fn process_position(
        &mut self,
        report: PositionReport,
        emit_time: i64,
    ) -> Result<Vec<OutputRecord>, ProcessError> {
        let vehicle_id = report.vehicle_id;
        let new_stop = stop_key(&report);
        let prior = self.vehicles.get(&vehicle_id).cloned().unwrap_or_default();
        if !self.legacy_validator_compat {
            self.update_active_accidents_for_position(vehicle_id, &report);
        }
        if prior.stopped_at != new_stop {
            if let Some(old_stop) = prior.stopped_at {
                self.remove_stopped_vehicle(old_stop, vehicle_id);
            }
        }

        let new_segment = travel_segment(&report);
        let left_segment = prior.current_segment.is_some() && prior.current_segment != new_segment;
        if left_segment {
            let finances = self.finances.entry(vehicle_id).or_default();
            if new_segment.is_some() {
                finances.balance = finances
                    .balance
                    .checked_add(finances.pending_toll)
                    .ok_or(ProcessError::ArithmeticOverflow("account balance"))?;
            }
            finances.pending_toll = 0;
        }

        let entered_segment = new_segment.is_some() && prior.current_segment != new_segment;
        let mut output = Vec::new();
        if entered_segment {
            let segment = new_segment.expect("checked as some");
            let minute = self.current_minute.unwrap_or(0);
            let stats = self.previous_minute_stats(segment, minute);
            let lav = self.lav_for(segment, minute);
            let toll = self.quote_toll(segment, stats, lav, minute)?;
            let finances = self.finances.entry(vehicle_id).or_default();
            finances.pending_toll = toll;
            finances.last_toll_alert_time = Some(report.time);
            output.push(OutputRecord::TollAlert {
                vehicle_id,
                time: report.time,
                emit: emit_time,
                lav,
                toll,
            });
        }

        if let Some(segment) = stats_segment(&report) {
            let by_vehicle = self.current_segment_speeds.entry(segment).or_default();
            let speed = by_vehicle.entry(vehicle_id).or_default();
            speed.speed_sum += report.speed_mph as u128;
            speed.observations += 1;
        }

        if !self.legacy_validator_compat {
            if let Some(key) = new_stop {
                self.add_stopped_report(key, vehicle_id, report.time);
            }
        }

        let accident_segments = if entered_segment {
            self.alertable_accidents(new_segment.expect("checked as some"), report.time)
        } else {
            Vec::new()
        };
        output.extend(
            accident_segments
                .into_iter()
                .map(|segment| OutputRecord::AccidentAlert {
                    time: report.time,
                    emit: emit_time,
                    vehicle_id,
                    segment,
                }),
        );

        self.vehicles.insert(
            vehicle_id,
            VehicleState {
                current_segment: new_segment,
                stopped_at: new_stop,
            },
        );
        Ok(output)
    }

    fn previous_minute_stats(
        &self,
        segment: SegmentKey,
        current_minute: i64,
    ) -> Option<MinuteSegmentStats> {
        let previous_minute = current_minute - 1;
        self.completed_minutes
            .iter()
            .find(|summary| summary.minute == previous_minute)
            .and_then(|summary| summary.segments.get(&segment).copied())
    }

    fn lav_for(&self, segment: SegmentKey, current_minute: i64) -> i64 {
        let oldest = current_minute - LAV_MINUTES;
        let mut total = 0.0;
        let mut count = 0_u32;
        for summary in &self.completed_minutes {
            if summary.minute < oldest || summary.minute >= current_minute {
                continue;
            }
            if let Some(stats) = summary.segments.get(&segment) {
                total += stats.average_speed;
                count += 1;
            }
        }
        if count == 0 {
            -1
        } else {
            (total / f64::from(count)).floor() as i64
        }
    }

    fn quote_toll(
        &self,
        segment: SegmentKey,
        previous_minute_stats: Option<MinuteSegmentStats>,
        lav: i64,
        current_minute: i64,
    ) -> Result<i64, ProcessError> {
        let vehicle_count = previous_minute_stats.map_or(0, |stats| stats.vehicle_count);
        if vehicle_count <= MAX_FREE_FLOW_VEHICLES
            || lav >= MIN_FREE_FLOW_LAV
            || self.has_downstream_accident(segment, current_minute)
        {
            return Ok(0);
        }
        let excess = i128::from(vehicle_count - MAX_FREE_FLOW_VEHICLES);
        let toll = 2_i128 * excess * excess;
        i64::try_from(toll).map_err(|_| ProcessError::ArithmeticOverflow("toll amount"))
    }

    fn has_downstream_accident(&self, segment: SegmentKey, current_minute: i64) -> bool {
        let (first, last, step) = match segment.direction {
            0 => (segment.segment, (segment.segment + 4).min(99), 1),
            _ => ((segment.segment - 4).max(0), segment.segment, 1),
        };
        if self.legacy_validator_compat {
            return (first..=last).step_by(step as usize).any(|candidate| {
                self.legacy_accident_windows
                    .is_active(segment.direction, candidate, current_minute)
            });
        }
        (first..=last).step_by(step as usize).any(|candidate| {
            let key = SegmentKey {
                segment: candidate,
                ..segment
            };
            self.active_accidents.get(&key).is_some_and(|accidents| {
                accidents
                    .values()
                    .any(|accident| current_minute >= accident.first_toll_minute)
            })
        })
    }

    fn alertable_accidents(&self, segment: SegmentKey, time: i64) -> Vec<i64> {
        let (first, last) = match segment.direction {
            0 => (segment.segment, (segment.segment + 4).min(99)),
            _ => ((segment.segment - 4).max(0), segment.segment),
        };
        let minute = time / SECONDS_PER_MINUTE;
        if self.legacy_validator_compat {
            return (first..=last)
                .filter(|candidate| {
                    self.legacy_accident_windows
                        .is_active(segment.direction, *candidate, minute)
                })
                .collect();
        }
        let mut accident_segments = Vec::new();
        for candidate in first..=last {
            let key = SegmentKey {
                segment: candidate,
                ..segment
            };
            if let Some(accidents) = self.active_accidents.get(&key) {
                if accidents
                    .values()
                    .any(|accident| minute >= accident.first_alert_minute)
                {
                    accident_segments.push(candidate);
                }
            }
        }
        accident_segments
    }

    fn add_stopped_report(&mut self, key: StopKey, vehicle_id: i64, time: i64) {
        let group = self.stopped.entry(key).or_default();
        let history = group.vehicles.entry(vehicle_id).or_default();
        match history.last_time {
            Some(previous) if previous == time => return,
            Some(previous) if time - previous == ACCIDENT_REPORT_INTERVAL => {
                history.last_time = Some(time);
                history.report_count = (history.report_count + 1).min(4);
            }
            _ => {
                history.streak_start = Some(time);
                history.last_time = Some(time);
                history.report_count = 1;
            }
        }
        if history.report_count < 4
            || self
                .active_accidents
                .get(&key.road_segment())
                .is_some_and(|accidents| accidents.contains_key(&key))
        {
            return;
        }

        let mut candidates: Vec<(i64, i64)> = group
            .vehicles
            .iter()
            .filter_map(|(id, state)| {
                (state.report_count >= 4).then_some((state.streak_start.unwrap_or(time), *id))
            })
            .collect();
        candidates.sort_unstable();
        let mut participants = None;
        for pair in candidates.windows(2) {
            if pair[1].0 - pair[0].0 <= ACCIDENT_REPORT_INTERVAL {
                participants = Some((pair[0], pair[1]));
                break;
            }
        }
        let Some((first, second)) = participants else {
            return;
        };

        let detection_time = second
            .0
            .max(first.0)
            .saturating_add(ACCIDENT_DETECTION_SECONDS);
        let accident = ActiveAccident {
            first_alert_minute: detection_time / SECONDS_PER_MINUTE + 1,
            first_toll_minute: detection_time / SECONDS_PER_MINUTE + 1,
            participants: [first.1, second.1].into_iter().collect(),
        };
        let road_segment = key.road_segment();
        for participant in &accident.participants {
            self.active_accidents_by_vehicle
                .entry(*participant)
                .or_default()
                .insert(key);
        }
        self.active_accidents
            .entry(road_segment)
            .or_default()
            .insert(key, accident);
    }

    fn remove_stopped_vehicle(&mut self, key: StopKey, vehicle_id: i64) {
        let remove_group = if let Some(group) = self.stopped.get_mut(&key) {
            group.vehicles.remove(&vehicle_id);
            group.vehicles.is_empty()
        } else {
            false
        };
        if remove_group {
            self.stopped.remove(&key);
        }
    }

    fn update_active_accidents_for_position(&mut self, vehicle_id: i64, report: &PositionReport) {
        let Some(candidate_keys) = self.active_accidents_by_vehicle.get(&vehicle_id) else {
            return;
        };
        let cleared: Vec<StopKey> = candidate_keys
            .iter()
            .copied()
            .filter(|stop_key| {
                report.expressway != stop_key.expressway
                    || report.direction != stop_key.direction
                    || report.position_feet.abs_diff(stop_key.position_feet) >= 10_560
            })
            .collect();
        for stop_key in cleared {
            self.remove_active_accident(stop_key.road_segment(), stop_key);
        }
    }

    fn remove_active_accident(&mut self, road_segment: SegmentKey, stop_key: StopKey) {
        let (accident, segment_is_empty) = {
            let Some(accidents) = self.active_accidents.get_mut(&road_segment) else {
                return;
            };
            let Some(accident) = accidents.remove(&stop_key) else {
                return;
            };
            (accident, accidents.is_empty())
        };
        if segment_is_empty {
            self.active_accidents.remove(&road_segment);
        }
        for participant in accident.participants {
            let remove_participant = if let Some(accident_keys) =
                self.active_accidents_by_vehicle.get_mut(&participant)
            {
                accident_keys.remove(&stop_key);
                accident_keys.is_empty()
            } else {
                false
            };
            if remove_participant {
                self.active_accidents_by_vehicle.remove(&participant);
            }
        }
    }

    fn account_balance(&self, request: AccountBalanceRequest, emit_time: i64) -> OutputRecord {
        let finances = self.finances.get(&request.vehicle_id);
        OutputRecord::AccountBalance {
            time: request.time,
            emit: emit_time,
            query_id: request.query_id,
            // The legacy validator expects a timestamp associated with the
            // latest toll alert. Its toll-alert time also marks when the
            // balance snapshot became current; before a vehicle's first
            // alert, the zero balance is valid at the query time.
            result_time: finances
                .and_then(|state| state.last_toll_alert_time)
                .unwrap_or(request.time),
            balance: finances.map_or(0, |state| state.balance),
        }
    }

    fn daily_expenditure(&self, request: DailyExpenditureRequest, emit_time: i64) -> OutputRecord {
        OutputRecord::DailyExpenditure {
            time: request.time,
            emit: emit_time,
            query_id: request.query_id,
            balance: self
                .toll_history
                .toll_for(request.vehicle_id, request.day, request.expressway)
                .unwrap_or(0),
        }
    }

    fn travel_time(&self, request: TravelTimeRequest) -> Result<OutputRecord, ProcessError> {
        // Type 4 uses -1 in the input Dir column; travel direction follows
        // the ordered start and end segments in the request.
        let (start_segment, end_segment) = (request.start_segment, request.end_segment);
        let direction = i64::from(start_segment > end_segment);

        let zero_based = if request.day_of_week == 0 || request.time_of_day == 0 {
            true
        } else if request.day_of_week == 7 || request.time_of_day == 1_440 {
            false
        } else {
            self.zero_based_travel_time
        };
        let target_day_of_week = if zero_based {
            request.day_of_week
        } else {
            request.day_of_week - 1
        };
        let current_day_of_week = (self.start_day_of_week + request.time / 86_400).rem_euclid(7);
        let start_minute = if zero_based {
            request.time_of_day
        } else {
            request.time_of_day - 1
        };
        let segment_count = start_segment.abs_diff(end_segment);
        let mut travel_time_seconds = 0.0;
        let mut toll = 0_i64;
        let mut arrival_seconds = (start_minute * SECONDS_PER_MINUTE) as f64;
        for offset in 0..segment_count {
            let offset = i64::try_from(offset)
                .map_err(|_| ProcessError::ArithmeticOverflow("travel-time segment offset"))?;
            let segment = if direction == 0 {
                start_segment + offset
            } else {
                start_segment - offset
            };
            let day_offset =
                (arrival_seconds / (24 * 60 * SECONDS_PER_MINUTE) as f64).floor() as i64;
            let day_of_week = (target_day_of_week + day_offset).rem_euclid(7);
            let seconds_into_day = arrival_seconds % (24 * 60 * SECONDS_PER_MINUTE) as f64;
            let minute_of_day = (seconds_into_day / SECONDS_PER_MINUTE as f64).floor() as i64 + 1;
            let Some(stats) = self.segment_history.average_stats_for_weekday(
                current_day_of_week,
                day_of_week,
                minute_of_day,
                request.expressway,
                direction,
                segment,
            ) else {
                continue;
            };
            let segment_time_seconds = if stats.lav > 0 {
                3_600.0 / stats.lav as f64
            } else {
                0.0
            };
            travel_time_seconds += segment_time_seconds;
            arrival_seconds += segment_time_seconds;
            toll = toll
                .checked_add(stats.toll)
                .ok_or(ProcessError::ArithmeticOverflow("travel-time toll"))?;
        }
        Ok(OutputRecord::TravelTimeEstimate {
            query_id: request.query_id,
            travel_time_seconds,
            toll,
        })
    }
}

/// An error returned while processing a Linear Road record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProcessError {
    /// A timestamp was lower than the previous timestamp.
    TimeWentBackwards {
        /// Previous accepted timestamp.
        previous: i64,
        /// Rejected timestamp.
        current: i64,
    },
    /// The configured simulation start day is outside zero-based 0–6.
    InvalidStartDayOfWeek(i64),
    /// A numeric result cannot fit the output's signed 64-bit fields.
    ArithmeticOverflow(&'static str),
}

impl fmt::Display for ProcessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimeWentBackwards { previous, current } => write!(
                formatter,
                "input time moved backwards from {previous} to {current}"
            ),
            Self::InvalidStartDayOfWeek(day) => {
                write!(formatter, "start day of week {day} is outside 0..=6")
            }
            Self::ArithmeticOverflow(value) => {
                write!(formatter, "Linear Road {value} overflowed")
            }
        }
    }
}

impl Error for ProcessError {}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct SegmentKey {
    expressway: i64,
    direction: i64,
    segment: i64,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct StopKey {
    expressway: i64,
    lane: i64,
    direction: i64,
    segment: i64,
    position_feet: i64,
}

impl StopKey {
    fn road_segment(self) -> SegmentKey {
        SegmentKey {
            expressway: self.expressway,
            direction: self.direction,
            segment: self.segment,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct SpeedAccumulator {
    speed_sum: u128,
    observations: u32,
}

#[derive(Clone, Copy, Debug)]
struct MinuteSegmentStats {
    average_speed: f64,
    vehicle_count: i64,
}

struct MinuteSummary {
    minute: i64,
    segments: HashMap<SegmentKey, MinuteSegmentStats>,
}

#[derive(Clone, Default)]
struct VehicleState {
    current_segment: Option<SegmentKey>,
    stopped_at: Option<StopKey>,
}

#[derive(Default)]
struct VehicleFinances {
    balance: i64,
    pending_toll: i64,
    last_toll_alert_time: Option<i64>,
}

#[derive(Default)]
struct StopGroup {
    vehicles: HashMap<i64, StopHistory>,
}

#[derive(Default)]
struct StopHistory {
    streak_start: Option<i64>,
    last_time: Option<i64>,
    report_count: u8,
}

struct ActiveAccident {
    first_alert_minute: i64,
    first_toll_minute: i64,
    participants: HashSet<i64>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct LegacyAccidentSegment {
    direction: i64,
    segment: i64,
}

#[derive(Clone, Copy)]
struct LegacyAccidentWindow {
    first_alert_minute: i64,
    last_active_minute: i64,
}

#[derive(Clone, Default)]
pub(crate) struct LegacyAccidentWindows {
    by_segment: HashMap<LegacyAccidentSegment, Vec<LegacyAccidentWindow>>,
}

impl LegacyAccidentWindows {
    pub(crate) fn add_position_group(
        &mut self,
        direction: i64,
        segment: i64,
        first_pair_time: i64,
        last_pair_time: i64,
    ) {
        self.by_segment
            .entry(LegacyAccidentSegment { direction, segment })
            .or_default()
            .push(LegacyAccidentWindow {
                first_alert_minute: first_pair_time.saturating_add(ACCIDENT_DETECTION_SECONDS)
                    / SECONDS_PER_MINUTE
                    + 1,
                last_active_minute: last_pair_time.saturating_add(LEGACY_VALIDATOR_STOP_DURATION)
                    / SECONDS_PER_MINUTE
                    + 1,
            });
    }

    pub(crate) fn is_active(&self, direction: i64, segment: i64, minute: i64) -> bool {
        self.by_segment
            .get(&LegacyAccidentSegment { direction, segment })
            .is_some_and(|windows| {
                windows.iter().any(|window| {
                    minute >= window.first_alert_minute && minute <= window.last_active_minute
                })
            })
    }
}

fn record_time(record: &InputRecord) -> i64 {
    match record {
        InputRecord::Position(report) => report.time,
        InputRecord::AccountBalance(request) => request.time,
        InputRecord::DailyExpenditure(request) => request.time,
        InputRecord::TravelTime(request) => request.time,
    }
}

fn stats_segment(report: &PositionReport) -> Option<SegmentKey> {
    (0..=99).contains(&report.segment).then_some(SegmentKey {
        expressway: report.expressway,
        direction: report.direction,
        segment: report.segment,
    })
}

fn travel_segment(report: &PositionReport) -> Option<SegmentKey> {
    (report.lane != 4).then(|| stats_segment(report)).flatten()
}

fn stop_key(report: &PositionReport) -> Option<StopKey> {
    // Match the bundled Linear Road validator, which filters to speed-zero
    // reports before applying the four-repeated-position stop condition.
    (report.speed_mph == 0 && (1..=3).contains(&report.lane) && (0..=99).contains(&report.segment))
        .then_some(StopKey {
            expressway: report.expressway,
            lane: report.lane,
            direction: report.direction,
            segment: report.segment,
            position_feet: report.position_feet,
        })
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use crate::{
        AccountBalanceRequest, InputRecord, PositionReport, SegmentHistoryStore, TollHistoryStore,
    };

    use super::{LegacyAccidentWindows, LinearRoadProcessor, ProcessError};

    fn position(time: i64, vehicle_id: i64, segment: i64, speed: i64) -> InputRecord {
        InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: speed,
            expressway: 0,
            lane: 1,
            direction: 0,
            segment,
            position_feet: segment * 5_280,
        })
    }

    #[test]
    fn issues_zero_toll_quote_when_free_flow_statistics_are_missing() {
        let mut processor = LinearRoadProcessor::new();
        let output = processor.process_at(position(0, 7, 2, 55), 12).unwrap();
        assert_eq!(
            output,
            vec![crate::OutputRecord::TollAlert {
                vehicle_id: 7,
                time: 0,
                emit: 12,
                lav: -1,
                toll: 0,
            }]
        );
    }

    #[test]
    fn calculates_toll_from_previous_minute_occupancy_and_five_lav_minutes() {
        let mut processor = LinearRoadProcessor::new();
        for vehicle_id in 0..51 {
            processor.process(position(0, vehicle_id, 2, 20)).unwrap();
        }
        for vehicle_id in 100..151 {
            processor.process(position(60, vehicle_id, 2, 35)).unwrap();
        }
        let outputs = processor.process(position(120, 300, 2, 45)).unwrap();
        assert!(
            matches!(
                outputs.as_slice(),
                [crate::OutputRecord::TollAlert {
                    lav: 27,
                    toll: 2,
                    ..
                }]
            ),
            "unexpected output: {outputs:?}"
        );
    }

    #[test]
    fn charges_the_pending_quote_when_a_vehicle_leaves_a_segment() {
        let mut processor = LinearRoadProcessor::new();
        for vehicle_id in 0..51 {
            processor.process(position(0, vehicle_id, 2, 35)).unwrap();
        }
        for vehicle_id in 100..151 {
            processor.process(position(60, vehicle_id, 2, 35)).unwrap();
        }
        processor.process(position(120, 300, 2, 45)).unwrap();
        let exit = processor.process(position(150, 300, 3, 45)).unwrap();
        assert!(matches!(
            exit.as_slice(),
            [crate::OutputRecord::TollAlert { toll: 0, .. }]
        ));
        let balance = processor
            .process(InputRecord::AccountBalance(AccountBalanceRequest {
                time: 180,
                vehicle_id: 300,
                query_id: 91,
            }))
            .unwrap();
        assert!(matches!(
            balance.as_slice(),
            [crate::OutputRecord::AccountBalance {
                result_time: 150,
                balance: 2,
                ..
            }]
        ));
    }

    #[test]
    fn does_not_charge_the_pending_quote_when_vehicle_exits_on_ramp() {
        let mut processor = LinearRoadProcessor::new();
        for vehicle_id in 0..51 {
            processor.process(position(0, vehicle_id, 2, 35)).unwrap();
        }
        for vehicle_id in 100..151 {
            processor.process(position(60, vehicle_id, 2, 35)).unwrap();
        }
        processor.process(position(120, 300, 2, 45)).unwrap();
        processor
            .process(InputRecord::Position(PositionReport {
                time: 150,
                vehicle_id: 300,
                speed_mph: 20,
                expressway: 0,
                lane: 4,
                direction: 0,
                segment: 2,
                position_feet: 15_000,
            }))
            .unwrap();
        let balance = processor
            .process(InputRecord::AccountBalance(AccountBalanceRequest {
                time: 150,
                vehicle_id: 300,
                query_id: 92,
            }))
            .unwrap();
        assert!(matches!(
            balance.as_slice(),
            [crate::OutputRecord::AccountBalance {
                result_time: 120,
                balance: 0,
                ..
            }]
        ));
    }

    #[test]
    fn alerts_an_upstream_vehicle_after_four_shared_stop_reports() {
        let mut processor = LinearRoadProcessor::new();
        let stopped_position = |time, vehicle_id| {
            InputRecord::Position(PositionReport {
                time,
                vehicle_id,
                speed_mph: 0,
                expressway: 0,
                lane: 1,
                direction: 0,
                segment: 5,
                position_feet: 26_500,
            })
        };
        for time in [0, 30, 60, 90] {
            processor.process(stopped_position(time, 1)).unwrap();
            processor.process(stopped_position(time, 2)).unwrap();
        }

        let too_early = processor.process(position(119, 3, 2, 45)).unwrap();
        assert!(
            !too_early
                .iter()
                .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
        );
        let alerts = processor.process(position(120, 4, 2, 45)).unwrap();
        assert!(alerts.iter().any(|record| matches!(
            record,
            crate::OutputRecord::AccidentAlert {
                vehicle_id: 4,
                segment: 5,
                ..
            }
        )));
    }

    #[test]
    fn accident_remains_until_a_participant_moves_two_miles() {
        let mut processor = LinearRoadProcessor::new();
        let stopped_position = |time, vehicle_id| {
            InputRecord::Position(PositionReport {
                time,
                vehicle_id,
                speed_mph: 0,
                expressway: 0,
                lane: 1,
                direction: 0,
                segment: 5,
                position_feet: 26_500,
            })
        };
        for time in [0, 30, 60, 90] {
            processor.process(stopped_position(time, 1)).unwrap();
            processor.process(stopped_position(time, 2)).unwrap();
        }
        processor.process(position(120, 3, 2, 45)).unwrap();
        processor.process(position(150, 1, 5, 45)).unwrap();
        let still_active = processor.process(position(180, 4, 2, 45)).unwrap();
        assert!(still_active.iter().any(|record| matches!(
            record,
            crate::OutputRecord::AccidentAlert { segment: 5, .. }
        )));

        processor.process(position(210, 1, 8, 45)).unwrap();
        assert!(!processor.active_accidents_by_vehicle.contains_key(&1));
        assert!(!processor.active_accidents_by_vehicle.contains_key(&2));
        let cleared = processor.process(position(240, 5, 2, 45)).unwrap();
        assert!(
            !cleared
                .iter()
                .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
        );
    }

    #[test]
    fn legacy_validator_mode_expires_accidents_after_its_fixed_duration() {
        let mut processor = LinearRoadProcessor::new();
        let mut windows = LegacyAccidentWindows::default();
        windows.add_position_group(0, 5, 0, 0);
        processor.set_legacy_validator_accident_windows(windows);

        let still_active = processor.process(position(239, 3, 2, 45)).unwrap();
        assert!(still_active.iter().any(|record| matches!(
            record,
            crate::OutputRecord::AccidentAlert { segment: 5, .. }
        )));
        let expired = processor.process(position(240, 4, 2, 45)).unwrap();
        assert!(
            !expired
                .iter()
                .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
        );
    }

    #[test]
    fn bundled_validator_requires_zero_speed_for_accident_candidates() {
        let mut processor = LinearRoadProcessor::new();
        let stopped_position = |time, vehicle_id| {
            InputRecord::Position(PositionReport {
                time,
                vehicle_id,
                speed_mph: 20,
                expressway: 0,
                lane: 1,
                direction: 0,
                segment: 5,
                position_feet: 26_500,
            })
        };
        for time in [0, 30, 60, 90, 120] {
            processor.process(stopped_position(time, 1)).unwrap();
            processor.process(stopped_position(time, 2)).unwrap();
        }
        let alerts = processor.process(position(150, 3, 2, 45)).unwrap();
        assert!(
            !alerts
                .iter()
                .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
        );
    }

    #[test]
    fn accident_suppresses_upstream_tolls_starting_in_the_following_minute() {
        let mut processor = LinearRoadProcessor::new();
        for vehicle_id in 0..51 {
            processor.process(position(0, vehicle_id, 2, 20)).unwrap();
        }
        let stopped_position = |time, vehicle_id| {
            InputRecord::Position(PositionReport {
                time,
                vehicle_id,
                speed_mph: 0,
                expressway: 0,
                lane: 1,
                direction: 0,
                segment: 5,
                position_feet: 26_500,
            })
        };
        processor.process(stopped_position(0, 1)).unwrap();
        processor.process(stopped_position(0, 2)).unwrap();
        processor.process(stopped_position(30, 1)).unwrap();
        processor.process(stopped_position(30, 2)).unwrap();
        for vehicle_id in 100..151 {
            processor.process(position(60, vehicle_id, 2, 35)).unwrap();
        }
        processor.process(stopped_position(60, 1)).unwrap();
        processor.process(stopped_position(60, 2)).unwrap();
        processor.process(stopped_position(90, 1)).unwrap();
        processor.process(stopped_position(90, 2)).unwrap();

        let before_next_minute = processor.process(position(100, 300, 2, 45)).unwrap();
        assert!(matches!(
            before_next_minute.as_slice(),
            [crate::OutputRecord::TollAlert { toll: 2, .. }]
        ));
        let after_minute_boundary = processor.process(position(120, 301, 2, 45)).unwrap();
        assert!(
            after_minute_boundary
                .iter()
                .any(|record| matches!(record, crate::OutputRecord::TollAlert { toll: 0, .. })),
            "unexpected output: {after_minute_boundary:?}"
        );
    }

    #[test]
    fn rejects_timestamps_that_move_backwards() {
        let mut processor = LinearRoadProcessor::new();
        processor.process(position(10, 7, 2, 55)).unwrap();
        let error = processor.process(position(9, 8, 2, 55)).unwrap_err();
        assert_eq!(
            error,
            ProcessError::TimeWentBackwards {
                previous: 10,
                current: 9,
            }
        );
    }

    #[test]
    fn historical_queries_use_ten_week_weekday_history_and_advance_arrival_time() {
        let segments = SegmentHistoryStore::from_reader(Cursor::new(concat!(
            "7,1,0,0,2,60,80,9\n",
            "14,1,0,0,2,40,100,11\n",
            "8,1,0,0,2,1,1,999\n",
            "7,2,0,0,3,30,80,18\n",
            "14,2,0,0,3,20,100,24\n",
            "7,3,0,0,4,100,0,0\n",
            "14,3,0,0,4,100,0,0\n",
        )))
        .unwrap();
        let mut processor =
            LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
        let travel = processor
            .process_at(
                InputRecord::TravelTime(crate::TravelTimeRequest {
                    time: 0,
                    vehicle_id: 7,
                    expressway: 0,
                    query_id: 5,
                    start_segment: 2,
                    end_segment: 4,
                    day_of_week: 0,
                    time_of_day: 0,
                }),
                0,
            )
            .unwrap();
        assert!(matches!(
            travel.as_slice(),
            [crate::OutputRecord::TravelTimeEstimate {
                travel_time_seconds,
                toll: 31,
                ..
            }] if (*travel_time_seconds - 216.0).abs() < 0.0001
        ));
    }

    #[test]
    fn travel_time_advances_weekday_when_the_route_crosses_midnight() {
        let segments = SegmentHistoryStore::from_reader(Cursor::new(concat!(
            "1,1440,0,0,2,60,80,5\n",
            "7,1,0,0,3,30,80,6\n",
        )))
        .unwrap();
        let mut processor =
            LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
        let travel = processor
            .process_at(
                InputRecord::TravelTime(crate::TravelTimeRequest {
                    time: 0,
                    vehicle_id: 7,
                    expressway: 0,
                    query_id: 6,
                    start_segment: 2,
                    end_segment: 4,
                    day_of_week: 6,
                    time_of_day: 1_439,
                }),
                0,
            )
            .unwrap();
        assert!(matches!(
            travel.as_slice(),
            [crate::OutputRecord::TravelTimeEstimate {
                travel_time_seconds,
                toll: 11,
                ..
            }] if (*travel_time_seconds - 180.0).abs() < 0.0001
        ));
    }

    #[test]
    fn travel_time_keeps_fractional_segment_seconds_for_later_history_lookups() {
        let mut rows = String::new();
        for day in [7, 14] {
            for (segment, minute) in [(0, 1), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)] {
                rows.push_str(&format!("{day},{minute},0,0,{segment},70,80,1\n"));
            }
            rows.push_str(&format!("{day},6,0,0,7,20,80,60\n"));
            rows.push_str(&format!("{day},7,0,0,7,70,80,7\n"));
        }
        let segments = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();
        let mut processor =
            LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
        let travel = processor
            .process_at(
                InputRecord::TravelTime(crate::TravelTimeRequest {
                    time: 0,
                    vehicle_id: 7,
                    expressway: 0,
                    query_id: 7,
                    start_segment: 0,
                    end_segment: 8,
                    day_of_week: 0,
                    time_of_day: 0,
                }),
                0,
            )
            .unwrap();
        assert!(matches!(
            travel.as_slice(),
            [crate::OutputRecord::TravelTimeEstimate {
                travel_time_seconds,
                toll: 14,
                ..
            }] if (*travel_time_seconds - (8.0 * 3_600.0 / 70.0)).abs() < 0.0001
        ));
    }
}
