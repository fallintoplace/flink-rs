// SPDX-License-Identifier: MIT OR Apache-2.0
//! Nexmark auction events and normalized query results.

use std::hash::{Hash, Hasher};

/// A person who sells or bids in the auction stream.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Person {
    /// Stable person identifier.
    pub id: u64,
    /// Person display name.
    pub name: String,
    /// Person city.
    pub city: String,
    /// Two-letter state used by the local-item query.
    pub state: String,
}

/// An auction opened by a seller.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Auction {
    /// Stable auction identifier.
    pub id: u64,
    /// Person who opened the auction.
    pub seller_id: u64,
    /// Auction category.
    pub category: u64,
    /// Event-time expiration in milliseconds.
    pub expires_at_ms: i64,
}

/// A bid for an open auction.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Bid {
    /// Auction being bid on.
    pub auction_id: u64,
    /// Person placing the bid.
    pub bidder_id: u64,
    /// Bid value in cents.
    pub price_cents: u64,
}

/// One generated Nexmark event.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum EventKind {
    /// A person event.
    Person(Person),
    /// An auction event.
    Auction(Auction),
    /// A bid event.
    Bid(Bid),
}

/// A Nexmark event with its source sequence number.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct NexmarkEvent {
    /// Zero-based position in the generated input.
    pub sequence: u64,
    /// Event payload.
    pub kind: EventKind,
}

/// Output record produced by one of the numbered Nexmark queries.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum NexmarkOutput {
    /// Q0: pass the original input event through unchanged.
    Query0PassThrough {
        /// Original source event.
        event: NexmarkEvent,
    },
    /// Q1: convert a bid from cents to euro cents.
    Query1CurrencyConversion {
        /// Source event sequence.
        event_id: u64,
        /// Auction being bid on.
        auction_id: u64,
        /// Person who placed the bid.
        bidder_id: u64,
        /// Converted bid value in euro cents.
        price_euro_cents: u64,
    },
    /// Q2: retain a selected bid.
    Query2SelectedBid {
        /// Source event sequence.
        event_id: u64,
        /// Auction being bid on.
        auction_id: u64,
        /// Person who placed the bid.
        bidder_id: u64,
        /// Bid value in cents.
        price_cents: u64,
    },
    /// Q3: recommend a local auction to a bidder.
    Query3LocalSuggestion {
        /// Auction created by the seller.
        auction_id: u64,
        /// Seller identifier.
        seller_id: u64,
        /// Seller display name.
        seller_name: String,
        /// Seller city.
        seller_city: String,
        /// Seller state.
        seller_state: String,
    },
    /// Q4: average winning bid price for one category and event-time window.
    Query4AveragePriceByCategory {
        /// Auction category.
        category: u64,
        /// Sum of winning bid prices in the event-time window.
        total_price_cents: u128,
        /// Number of winning bids in the event-time window.
        winning_bid_count: u64,
    },
    /// Q5: one of the highest bid-count auctions in a sliding window.
    Query5HotItem {
        /// Auction identifier.
        auction_id: u64,
        /// Bid count in the sliding event-time window.
        bid_count: u64,
    },
    /// Q6: rolling average over a seller's latest closed auctions.
    Query6AverageSellingPriceBySeller {
        /// Seller identifier.
        seller_id: u64,
        /// Sum of the seller's latest winning bid prices.
        total_price_cents: u128,
        /// Number of auctions represented in the rolling average.
        auction_count: u64,
    },
    /// Q7: the highest bid in an event-time window.
    Query7HighestBid {
        /// Source event sequence.
        event_id: u64,
        /// Auction being bid on.
        auction_id: u64,
        /// Person who placed the bid.
        bidder_id: u64,
        /// Highest bid value in the event-time window.
        price_cents: u64,
    },
    /// Q8: a new person creating an auction.
    Query8NewAuction {
        /// Person who created the auction.
        person_id: u64,
        /// Person display name.
        person_name: String,
        /// Person city.
        person_city: String,
        /// Person state.
        person_state: String,
        /// New auction identifier.
        auction_id: u64,
        /// Auction category.
        category: u64,
    },
    /// Q9: the winning bid for one auction.
    Query9WinningBid {
        /// Source event sequence of the winning bid.
        event_id: u64,
        /// Auction identifier.
        auction_id: u64,
        /// Seller identifier.
        seller_id: u64,
        /// Person who placed the winning bid.
        bidder_id: u64,
        /// Winning bid value in cents.
        price_cents: u64,
    },
    /// Q10: a source event sent to the local log sink.
    Query10LoggedEvent {
        /// Original event sent to the log sink.
        event: NexmarkEvent,
    },
    /// Q11: number of bids by a user in one event-time session.
    Query11UserSession {
        /// Person who placed the bids.
        bidder_id: u64,
        /// Number of bids in the session.
        bid_count: u64,
    },
    /// Q12: number of bids by a user in one processing-time window.
    Query12ProcessingTimeWindow {
        /// Person who placed the bids.
        bidder_id: u64,
        /// Number of bids in the processing-time window.
        bid_count: u64,
    },
}

impl NexmarkOutput {
    /// Returns the numbered query that produced this record.
    pub const fn query_number(&self) -> u8 {
        match self {
            Self::Query0PassThrough { .. } => 0,
            Self::Query1CurrencyConversion { .. } => 1,
            Self::Query2SelectedBid { .. } => 2,
            Self::Query3LocalSuggestion { .. } => 3,
            Self::Query4AveragePriceByCategory { .. } => 4,
            Self::Query5HotItem { .. } => 5,
            Self::Query6AverageSellingPriceBySeller { .. } => 6,
            Self::Query7HighestBid { .. } => 7,
            Self::Query8NewAuction { .. } => 8,
            Self::Query9WinningBid { .. } => 9,
            Self::Query10LoggedEvent { .. } => 10,
            Self::Query11UserSession { .. } => 11,
            Self::Query12ProcessingTimeWindow { .. } => 12,
        }
    }

    /// Returns the stable fingerprint used by the local runner's sink.
    pub fn fingerprint(&self) -> u64 {
        let mut hasher = FnvHasher::default();
        self.hash(&mut hasher);
        hasher.finish()
    }
}

#[derive(Default)]
struct FnvHasher(u64);

impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        if self.0 == 0 {
            0xcbf29ce484222325
        } else {
            self.0
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.finish();
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        self.0 = hash;
    }
}
