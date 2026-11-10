// SPDX-License-Identifier: MIT OR Apache-2.0
//! Deterministic bounded Nexmark-shaped polling source.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use flink_rs_streaming::{PollingSource, PollingSourcePoll, StreamElement, StreamRecord};

use crate::model::{Auction, Bid, EventKind, NexmarkEvent, Person};

const PERSONS: u64 = 20;
const EVENTS_IN_FIRST_CYCLES: usize = 20 * 6;
const EVENT_TIME_STEP_MS: i64 = 1_000;
pub(crate) const AUCTION_DURATION_MS: i64 = 30_000;

pub(crate) struct NexmarkSource {
    event_count: usize,
    next_index: usize,
    processing_time: Option<Arc<AtomicI64>>,
    processing_window_ms: i64,
}

impl NexmarkSource {
    pub(crate) fn new(
        event_count: usize,
        processing_time: Option<Arc<AtomicI64>>,
        processing_window_ms: i64,
    ) -> Self {
        Self {
            event_count,
            next_index: 0,
            processing_time,
            processing_window_ms,
        }
    }
}

impl PollingSource<NexmarkEvent> for NexmarkSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<std::time::Duration>,
    ) -> Result<PollingSourcePoll<NexmarkEvent>, String> {
        if self.next_index == self.event_count {
            self.advance_processing_time_to_window_end()?;
            return Ok(PollingSourcePoll::Finished);
        }

        let index = self.next_index;
        self.next_index += 1;
        if let Some(processing_time) = &self.processing_time {
            let time = i64::try_from(index)
                .map_err(|_| "processing-time source index exceeds i64".to_owned())?;
            processing_time.store(time, Ordering::SeqCst);
        }

        let (event, timestamp) = event_at(index)?;
        Ok(PollingSourcePoll::Event(StreamElement::Record(
            StreamRecord::with_timestamp(event, timestamp),
        )))
    }
}

impl NexmarkSource {
    fn advance_processing_time_to_window_end(&self) -> Result<(), String> {
        let Some(processing_time) = &self.processing_time else {
            return Ok(());
        };
        if self.event_count == 0 {
            return Ok(());
        }

        let event_count = i64::try_from(self.event_count)
            .map_err(|_| "processing-time event count exceeds i64".to_owned())?;
        let window_count = event_count
            .checked_add(self.processing_window_ms - 1)
            .ok_or_else(|| "processing-time boundary overflowed".to_owned())?
            / self.processing_window_ms;
        let boundary = window_count
            .checked_mul(self.processing_window_ms)
            .ok_or_else(|| "processing-time boundary overflowed".to_owned())?;
        processing_time.store(boundary, Ordering::SeqCst);
        Ok(())
    }
}

fn event_at(index: usize) -> Result<(NexmarkEvent, i64), String> {
    let (cycle, position) = if index < EVENTS_IN_FIRST_CYCLES {
        (index / 6, index % 6)
    } else {
        let offset = index - EVENTS_IN_FIRST_CYCLES;
        (20 + offset / 5, 1 + offset % 5)
    };
    let cycle = u64::try_from(cycle).map_err(|_| "event cycle exceeds u64".to_owned())?;
    let sequence = u64::try_from(index).map_err(|_| "event index exceeds u64".to_owned())?;
    let timestamp = i64::try_from(cycle)
        .ok()
        .and_then(|cycle| cycle.checked_mul(EVENT_TIME_STEP_MS))
        .ok_or_else(|| "event timestamp exceeds i64".to_owned())?;
    let seller_id = cycle % PERSONS;

    let kind = match position {
        0 => EventKind::Person(Person {
            id: seller_id,
            name: format!("person-{seller_id}"),
            city: format!("city-{}", seller_id % 8),
            state: match seller_id % 4 {
                0 => "CA",
                1 => "OR",
                2 => "ID",
                _ => "NY",
            }
            .to_owned(),
        }),
        1 => EventKind::Auction(Auction {
            id: cycle + 1,
            seller_id,
            category: cycle % 11,
            expires_at_ms: timestamp
                .checked_add(AUCTION_DURATION_MS)
                .ok_or_else(|| "auction expiry exceeds i64".to_owned())?,
        }),
        bid_position => {
            let bid_position = u64::try_from(bid_position - 2)
                .map_err(|_| "bid position exceeds u64".to_owned())?;
            EventKind::Bid(Bid {
                auction_id: cycle + 1,
                bidder_id: (cycle + bid_position) % 97,
                price_cents: 10_000 + (cycle % 1_000) * 10 + bid_position * 50,
            })
        }
    };

    Ok((NexmarkEvent { sequence, kind }, timestamp))
}

#[cfg(test)]
mod tests {
    use super::event_at;
    use crate::model::EventKind;

    #[test]
    fn emits_people_auctions_and_four_ordered_bids_per_auction() {
        let events = (0..11)
            .map(|index| event_at(index).unwrap())
            .collect::<Vec<_>>();

        assert!(matches!(events[0].0.kind, EventKind::Person(_)));
        assert!(matches!(events[1].0.kind, EventKind::Auction(_)));
        assert!(
            events[2..6]
                .iter()
                .all(|(event, _)| matches!(event.kind, EventKind::Bid(_)))
        );

        let EventKind::Bid(first_bid) = &events[2].0.kind else {
            unreachable!();
        };
        let EventKind::Bid(last_bid) = &events[5].0.kind else {
            unreachable!();
        };
        assert_eq!(first_bid.auction_id, last_bid.auction_id);
        assert!(last_bid.price_cents > first_bid.price_cents);
        assert_eq!(events[2].1, events[5].1);
    }

    #[test]
    fn emits_each_seller_once_then_reuses_people_for_later_auctions() {
        assert!(matches!(
            event_at(114).unwrap().0.kind,
            EventKind::Person(_)
        ));
        assert!(matches!(
            event_at(120).unwrap().0.kind,
            EventKind::Auction(_)
        ));
    }
}
