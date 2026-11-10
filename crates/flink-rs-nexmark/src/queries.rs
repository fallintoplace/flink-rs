// SPDX-License-Identifier: MIT OR Apache-2.0
//! Numbered Nexmark query pipelines built from the public DataStream API.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, DataStream, EventTimeSessionWindows, ExecutionEnvironment,
    RichFlatMapFunction, SlidingEventTimeWindows, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows,
};

use crate::NexmarkConfig;
use crate::generator::AUCTION_DURATION_MS;
use crate::model::{Auction, Bid, EventKind, NexmarkEvent, NexmarkOutput, Person};

/// One of the 13 numbered Nexmark queries.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum NexmarkQuery {
    /// Q0: pass-through.
    Q0,
    /// Q1: currency conversion.
    Q1,
    /// Q2: bid selection.
    Q2,
    /// Q3: local item suggestion.
    Q3,
    /// Q4: average price by category.
    Q4,
    /// Q5: hot items.
    Q5,
    /// Q6: average selling price by seller.
    Q6,
    /// Q7: highest bid.
    Q7,
    /// Q8: monitor new users.
    Q8,
    /// Q9: winning bids.
    Q9,
    /// Q10: log events.
    Q10,
    /// Q11: user sessions.
    Q11,
    /// Q12: processing-time windows.
    Q12,
}

impl NexmarkQuery {
    /// All numbered queries in ascending order.
    pub const ALL: [Self; 13] = [
        Self::Q0,
        Self::Q1,
        Self::Q2,
        Self::Q3,
        Self::Q4,
        Self::Q5,
        Self::Q6,
        Self::Q7,
        Self::Q8,
        Self::Q9,
        Self::Q10,
        Self::Q11,
        Self::Q12,
    ];

    /// Returns the query number.
    pub const fn number(self) -> u8 {
        match self {
            Self::Q0 => 0,
            Self::Q1 => 1,
            Self::Q2 => 2,
            Self::Q3 => 3,
            Self::Q4 => 4,
            Self::Q5 => 5,
            Self::Q6 => 6,
            Self::Q7 => 7,
            Self::Q8 => 8,
            Self::Q9 => 9,
            Self::Q10 => 10,
            Self::Q11 => 11,
            Self::Q12 => 12,
        }
    }
}

impl std::fmt::Display for NexmarkQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "q{}", self.number())
    }
}

impl std::str::FromStr for NexmarkQuery {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let value = value.trim().to_ascii_lowercase();
        let number = value.strip_prefix('q').unwrap_or(&value);
        match number.parse::<u8>() {
            Ok(number @ 0..=12) => Ok(Self::ALL[usize::from(number)]),
            _ => Err(format!(
                "unknown Nexmark query {value:?}; expected 0 through 12"
            )),
        }
    }
}

pub(crate) fn build_input(
    environment: &ExecutionEnvironment,
    event_count: usize,
    processing_window_ms: i64,
    processing_time: Option<std::sync::Arc<std::sync::atomic::AtomicI64>>,
) -> DataStream<NexmarkEvent> {
    environment.from_polling_source(move || {
        crate::generator::NexmarkSource::new(
            event_count,
            processing_time.clone(),
            processing_window_ms,
        )
    })
}

pub(crate) fn build_query(
    input: DataStream<NexmarkEvent>,
    query: NexmarkQuery,
    config: &NexmarkConfig,
) -> DataStream<NexmarkOutput> {
    match query {
        NexmarkQuery::Q0 => input.map(|event| NexmarkOutput::Query0PassThrough {
            event: event.clone(),
        }),
        NexmarkQuery::Q1 => input.flat_map(|event| match &event.kind {
            EventKind::Bid(bid) => vec![NexmarkOutput::Query1CurrencyConversion {
                event_id: event.sequence,
                auction_id: bid.auction_id,
                bidder_id: bid.bidder_id,
                price_euro_cents: ((u128::from(bid.price_cents) * 896) / 1_000) as u64,
            }],
            EventKind::Person(_) | EventKind::Auction(_) => Vec::new(),
        }),
        NexmarkQuery::Q2 => input.flat_map(|event| match &event.kind {
            EventKind::Bid(bid) if bid.auction_id % 123 == 0 => {
                vec![NexmarkOutput::Query2SelectedBid {
                    event_id: event.sequence,
                    auction_id: bid.auction_id,
                    bidder_id: bid.bidder_id,
                    price_cents: bid.price_cents,
                }]
            }
            EventKind::Person(_) | EventKind::Auction(_) | EventKind::Bid(_) => Vec::new(),
        }),
        NexmarkQuery::Q3 => {
            input.flat_map_rich::<NexmarkOutput, _, _>(LocalItemSuggestion::default)
        }
        NexmarkQuery::Q4 => {
            let window_ms = config.window_size_ms;
            winning_bids(input)
                .key_by(|bid| bid.category)
                .window(
                    SlidingEventTimeWindows::new(window_ms, config.sliding_period_ms, 0)
                        .expect("validated windows"),
                )
                .aggregate(CategoryAverage)
        }
        NexmarkQuery::Q5 => {
            let size_ms = config.window_size_ms;
            let slide_ms = config.sliding_period_ms;
            input
                .flat_map(|event| match &event.kind {
                    EventKind::Bid(bid) => vec![AuctionBidEvent {
                        auction_id: bid.auction_id,
                    }],
                    EventKind::Person(_) | EventKind::Auction(_) => Vec::new(),
                })
                .key_by(|bid| bid.auction_id)
                .window(
                    SlidingEventTimeWindows::new(size_ms, slide_ms, 0).expect("validated windows"),
                )
                .aggregate(AuctionBidCount)
                .key_by(|_| 0_u8)
                .window(TumblingEventTimeWindows::new(slide_ms, 0).expect("validated window"))
                .aggregate(TopAuctionCounts)
                .flat_map(|items| {
                    items
                        .iter()
                        .map(|item| NexmarkOutput::Query5HotItem {
                            auction_id: item.auction_id,
                            bid_count: item.bid_count,
                        })
                        .collect::<Vec<_>>()
                })
        }
        NexmarkQuery::Q6 => winning_bids(input)
            .map(RollingSellerBid::first)
            .key_by(|bid| bid.seller_id)
            .reduce(append_rolling_seller_bid)
            .map(|bid| NexmarkOutput::Query6AverageSellingPriceBySeller {
                seller_id: bid.seller_id,
                total_price_cents: bid.total_price_cents,
                auction_count: bid.prices.len() as u64,
            }),
        NexmarkQuery::Q7 => {
            let window_ms = config.window_size_ms;
            input
                .flat_map(|event| match &event.kind {
                    EventKind::Bid(bid) => vec![event_with_bid(event.sequence, bid)],
                    EventKind::Person(_) | EventKind::Auction(_) => Vec::new(),
                })
                .key_by(|_| 0_u8)
                .window(TumblingEventTimeWindows::new(window_ms, 0).expect("validated window"))
                .max_by(|bid| bid.bid.price_cents, true)
                .map(|bid| NexmarkOutput::Query7HighestBid {
                    event_id: bid.event_id,
                    auction_id: bid.bid.auction_id,
                    bidder_id: bid.bid.bidder_id,
                    price_cents: bid.bid.price_cents,
                })
        }
        NexmarkQuery::Q8 => input
            .flat_map(|event| match &event.kind {
                EventKind::Person(person) => vec![PersonAuctionEvent::Person(person.clone())],
                EventKind::Auction(auction) => {
                    vec![PersonAuctionEvent::Auction(auction.clone())]
                }
                EventKind::Bid(_) => Vec::new(),
            })
            .key_by(|event| match event {
                PersonAuctionEvent::Person(person) => person.id,
                PersonAuctionEvent::Auction(auction) => auction.seller_id,
            })
            .window(
                TumblingEventTimeWindows::new(config.window_size_ms, 0).expect("validated window"),
            )
            .aggregate(PersonAuctionJoin)
            .flat_map(|auctions| {
                auctions
                    .iter()
                    .map(|auction| NexmarkOutput::Query8NewAuction {
                        person_id: auction.person_id,
                        person_name: auction.person_name.clone(),
                        person_city: auction.person_city.clone(),
                        person_state: auction.person_state.clone(),
                        auction_id: auction.auction_id,
                        category: auction.category,
                    })
                    .collect::<Vec<_>>()
            }),
        NexmarkQuery::Q9 => winning_bids(input).map(|bid| NexmarkOutput::Query9WinningBid {
            event_id: bid.event_id,
            auction_id: bid.auction_id,
            seller_id: bid.seller_id,
            bidder_id: bid.bidder_id,
            price_cents: bid.price_cents,
        }),
        NexmarkQuery::Q10 => input.map(|event| NexmarkOutput::Query10LoggedEvent {
            event: event.clone(),
        }),
        NexmarkQuery::Q11 => {
            let gap = Duration::from_millis(config.session_gap_ms as u64);
            input
                .flat_map(|event| match &event.kind {
                    EventKind::Bid(bid) => vec![bid.clone()],
                    EventKind::Person(_) | EventKind::Auction(_) => Vec::new(),
                })
                .key_by(|bid| bid.bidder_id)
                .window(EventTimeSessionWindows::with_gap(gap).expect("validated session gap"))
                .aggregate(BidderBidCount)
                .map(|count| NexmarkOutput::Query11UserSession {
                    bidder_id: count.bidder_id,
                    bid_count: count.bid_count,
                })
        }
        NexmarkQuery::Q12 => {
            let window_ms = config.processing_time_window_ms;
            input
                .flat_map(|event| match &event.kind {
                    EventKind::Bid(bid) => vec![bid.clone()],
                    EventKind::Person(_) | EventKind::Auction(_) => Vec::new(),
                })
                .key_by(|bid| bid.bidder_id)
                .processing_time_window(
                    TumblingProcessingTimeWindows::new(window_ms, 0)
                        .expect("validated processing-time window"),
                )
                .aggregate(BidderBidCount)
                .map(|count| NexmarkOutput::Query12ProcessingTimeWindow {
                    bidder_id: count.bidder_id,
                    bid_count: count.bid_count,
                })
        }
    }
}

fn event_with_bid(event_id: u64, bid: &Bid) -> EventBid {
    EventBid {
        event_id,
        bid: bid.clone(),
    }
}

fn enriched_bids(input: DataStream<NexmarkEvent>) -> DataStream<EnrichedBid> {
    input.flat_map_rich::<EnrichedBid, _, _>(AuctionBidJoin::default)
}

fn winning_bids(input: DataStream<NexmarkEvent>) -> DataStream<EnrichedBid> {
    enriched_bids(input)
        .key_by(|bid| bid.auction_id)
        .window(
            EventTimeSessionWindows::with_gap(Duration::from_millis(AUCTION_DURATION_MS as u64))
                .expect("valid auction duration"),
        )
        .max_by(|bid| bid.price_cents, true)
}

#[derive(Clone)]
struct EventBid {
    event_id: u64,
    bid: Bid,
}

#[derive(Clone)]
struct EnrichedBid {
    event_id: u64,
    auction_id: u64,
    seller_id: u64,
    category: u64,
    bidder_id: u64,
    price_cents: u64,
}

#[derive(Default)]
struct AuctionBidJoin {
    auctions: HashMap<u64, Auction>,
}

impl RichFlatMapFunction<NexmarkEvent, EnrichedBid> for AuctionBidJoin {
    fn flat_map(&mut self, event: &NexmarkEvent) -> Result<Vec<EnrichedBid>, String> {
        match &event.kind {
            EventKind::Auction(auction) => {
                self.auctions.insert(auction.id, auction.clone());
                Ok(Vec::new())
            }
            EventKind::Bid(bid) => Ok(self
                .auctions
                .get(&bid.auction_id)
                .map(|auction| {
                    vec![EnrichedBid {
                        event_id: event.sequence,
                        auction_id: bid.auction_id,
                        seller_id: auction.seller_id,
                        category: auction.category,
                        bidder_id: bid.bidder_id,
                        price_cents: bid.price_cents,
                    }]
                })
                .unwrap_or_default()),
            EventKind::Person(_) => Ok(Vec::new()),
        }
    }
}

#[derive(Default)]
struct LocalItemSuggestion {
    people: HashMap<u64, Person>,
    pending_auctions: HashMap<u64, Vec<Auction>>,
}

impl RichFlatMapFunction<NexmarkEvent, NexmarkOutput> for LocalItemSuggestion {
    fn flat_map(&mut self, event: &NexmarkEvent) -> Result<Vec<NexmarkOutput>, String> {
        match &event.kind {
            EventKind::Person(person) => {
                self.people.insert(person.id, person.clone());
                let auctions = self.pending_auctions.remove(&person.id).unwrap_or_default();
                Ok(suggestions_for_person(person, auctions))
            }
            EventKind::Auction(auction) => {
                if let Some(person) = self.people.get(&auction.seller_id) {
                    Ok(suggestions_for_person(person, vec![auction.clone()]))
                } else {
                    self.pending_auctions
                        .entry(auction.seller_id)
                        .or_default()
                        .push(auction.clone());
                    Ok(Vec::new())
                }
            }
            EventKind::Bid(_) => Ok(Vec::new()),
        }
    }
}

fn suggestions_for_person(person: &Person, auctions: Vec<Auction>) -> Vec<NexmarkOutput> {
    if !matches!(person.state.as_str(), "CA" | "OR" | "ID") {
        return Vec::new();
    }
    auctions
        .into_iter()
        .filter(|auction| auction.category == 10)
        .map(|auction| NexmarkOutput::Query3LocalSuggestion {
            auction_id: auction.id,
            seller_id: person.id,
            seller_name: person.name.clone(),
            seller_city: person.city.clone(),
            seller_state: person.state.clone(),
        })
        .collect()
}

enum PersonAuctionEvent {
    Person(Person),
    Auction(Auction),
}

#[derive(Default)]
struct PersonAuctionAccumulator {
    person: Option<Person>,
    auctions: Vec<Auction>,
}

struct JoinedAuction {
    person_id: u64,
    person_name: String,
    person_city: String,
    person_state: String,
    auction_id: u64,
    category: u64,
}

struct PersonAuctionJoin;

impl AggregateFunction<PersonAuctionEvent, PersonAuctionAccumulator, Vec<JoinedAuction>>
    for PersonAuctionJoin
{
    fn create_accumulator(&self) -> PersonAuctionAccumulator {
        PersonAuctionAccumulator::default()
    }

    fn add(
        &self,
        value: &PersonAuctionEvent,
        mut accumulator: PersonAuctionAccumulator,
    ) -> PersonAuctionAccumulator {
        match value {
            PersonAuctionEvent::Person(person) => accumulator.person = Some(person.clone()),
            PersonAuctionEvent::Auction(auction) => accumulator.auctions.push(auction.clone()),
        }
        accumulator
    }

    fn get_result(&self, accumulator: &PersonAuctionAccumulator) -> Vec<JoinedAuction> {
        let Some(person) = accumulator.person.as_ref() else {
            return Vec::new();
        };
        accumulator
            .auctions
            .iter()
            .map(|auction| JoinedAuction {
                person_id: person.id,
                person_name: person.name.clone(),
                person_city: person.city.clone(),
                person_state: person.state.clone(),
                auction_id: auction.id,
                category: auction.category,
            })
            .collect()
    }

    fn merge(
        &self,
        mut left: PersonAuctionAccumulator,
        right: PersonAuctionAccumulator,
    ) -> PersonAuctionAccumulator {
        if left.person.is_none() {
            left.person = right.person;
        }
        left.auctions.extend(right.auctions);
        left
    }
}

struct CategoryAccumulator {
    category: u64,
    total_price_cents: u128,
    winning_bid_count: u64,
}

struct CategoryAverage;

impl AggregateFunction<EnrichedBid, CategoryAccumulator, NexmarkOutput> for CategoryAverage {
    fn create_accumulator(&self) -> CategoryAccumulator {
        CategoryAccumulator {
            category: 0,
            total_price_cents: 0,
            winning_bid_count: 0,
        }
    }

    fn add(
        &self,
        value: &EnrichedBid,
        mut accumulator: CategoryAccumulator,
    ) -> CategoryAccumulator {
        accumulator.category = value.category;
        accumulator.total_price_cents += u128::from(value.price_cents);
        accumulator.winning_bid_count += 1;
        accumulator
    }

    fn get_result(&self, accumulator: &CategoryAccumulator) -> NexmarkOutput {
        NexmarkOutput::Query4AveragePriceByCategory {
            category: accumulator.category,
            total_price_cents: accumulator.total_price_cents,
            winning_bid_count: accumulator.winning_bid_count,
        }
    }

    fn merge(&self, left: CategoryAccumulator, right: CategoryAccumulator) -> CategoryAccumulator {
        CategoryAccumulator {
            category: left.category,
            total_price_cents: left.total_price_cents + right.total_price_cents,
            winning_bid_count: left.winning_bid_count + right.winning_bid_count,
        }
    }
}

#[derive(Clone, Copy)]
struct AuctionBidEvent {
    auction_id: u64,
}

#[derive(Clone, Copy)]
struct AuctionCount {
    auction_id: u64,
    bid_count: u64,
}

struct AuctionBidCount;

impl AggregateFunction<AuctionBidEvent, AuctionCount, AuctionCount> for AuctionBidCount {
    fn create_accumulator(&self) -> AuctionCount {
        AuctionCount {
            auction_id: 0,
            bid_count: 0,
        }
    }

    fn add(&self, value: &AuctionBidEvent, mut accumulator: AuctionCount) -> AuctionCount {
        accumulator.auction_id = value.auction_id;
        accumulator.bid_count += 1;
        accumulator
    }

    fn get_result(&self, accumulator: &AuctionCount) -> AuctionCount {
        *accumulator
    }

    fn merge(&self, mut left: AuctionCount, right: AuctionCount) -> AuctionCount {
        left.bid_count += right.bid_count;
        left
    }
}

struct TopAuctionCounts;

impl AggregateFunction<AuctionCount, Vec<AuctionCount>, Vec<AuctionCount>> for TopAuctionCounts {
    fn create_accumulator(&self) -> Vec<AuctionCount> {
        Vec::new()
    }

    fn add(&self, value: &AuctionCount, mut accumulator: Vec<AuctionCount>) -> Vec<AuctionCount> {
        accumulator.push(*value);
        accumulator
    }

    fn get_result(&self, accumulator: &Vec<AuctionCount>) -> Vec<AuctionCount> {
        let mut top = accumulator.clone();
        top.sort_by(|left, right| {
            right
                .bid_count
                .cmp(&left.bid_count)
                .then_with(|| left.auction_id.cmp(&right.auction_id))
        });
        top.truncate(10);
        top
    }

    fn merge(&self, mut left: Vec<AuctionCount>, right: Vec<AuctionCount>) -> Vec<AuctionCount> {
        left.extend(right);
        left
    }
}

#[derive(Clone)]
struct RollingSellerBid {
    seller_id: u64,
    prices: VecDeque<u64>,
    total_price_cents: u128,
}

impl RollingSellerBid {
    fn first(bid: &EnrichedBid) -> Self {
        Self {
            seller_id: bid.seller_id,
            prices: VecDeque::from([bid.price_cents]),
            total_price_cents: u128::from(bid.price_cents),
        }
    }
}

fn append_rolling_seller_bid(
    previous: &RollingSellerBid,
    current: &RollingSellerBid,
) -> RollingSellerBid {
    let next_price = *current.prices.back().expect("one input auction price");
    let mut prices = previous.prices.clone();
    let mut total_price_cents = previous.total_price_cents + u128::from(next_price);
    prices.push_back(next_price);
    if prices.len() > 10 {
        total_price_cents -= u128::from(prices.pop_front().expect("over ten prices"));
    }
    RollingSellerBid {
        seller_id: previous.seller_id,
        prices,
        total_price_cents,
    }
}

#[derive(Clone)]
struct BidderCount {
    bidder_id: u64,
    bid_count: u64,
}

struct BidderBidCount;

impl AggregateFunction<Bid, BidderCount, BidderCount> for BidderBidCount {
    fn create_accumulator(&self) -> BidderCount {
        BidderCount {
            bidder_id: 0,
            bid_count: 0,
        }
    }

    fn add(&self, value: &Bid, mut accumulator: BidderCount) -> BidderCount {
        accumulator.bidder_id = value.bidder_id;
        accumulator.bid_count += 1;
        accumulator
    }

    fn get_result(&self, accumulator: &BidderCount) -> BidderCount {
        accumulator.clone()
    }

    fn merge(&self, mut left: BidderCount, right: BidderCount) -> BidderCount {
        left.bid_count += right.bid_count;
        left
    }
}

#[cfg(test)]
mod tests {
    use super::LocalItemSuggestion;
    use crate::model::{Auction, EventKind, NexmarkEvent, NexmarkOutput, Person};
    use flink_rs_streaming::RichFlatMapFunction;

    #[test]
    fn q3_joins_auction_before_person_and_filters_nonlocal_categories() {
        let mut query = LocalItemSuggestion::default();
        let auction = NexmarkEvent {
            sequence: 1,
            kind: EventKind::Auction(Auction {
                id: 77,
                seller_id: 9,
                category: 10,
                expires_at_ms: 30_000,
            }),
        };
        let person = NexmarkEvent {
            sequence: 2,
            kind: EventKind::Person(Person {
                id: 9,
                name: "seller-9".to_owned(),
                city: "city-1".to_owned(),
                state: "OR".to_owned(),
            }),
        };

        assert!(query.flat_map(&auction).unwrap().is_empty());
        assert_eq!(
            query.flat_map(&person).unwrap(),
            vec![NexmarkOutput::Query3LocalSuggestion {
                auction_id: 77,
                seller_id: 9,
                seller_name: "seller-9".to_owned(),
                seller_city: "city-1".to_owned(),
                seller_state: "OR".to_owned(),
            }]
        );

        let nonlocal_person = NexmarkEvent {
            sequence: 3,
            kind: EventKind::Person(Person {
                id: 10,
                name: "seller-10".to_owned(),
                city: "city-2".to_owned(),
                state: "NY".to_owned(),
            }),
        };
        let nonlocal_auction = NexmarkEvent {
            sequence: 4,
            kind: EventKind::Auction(Auction {
                id: 78,
                seller_id: 10,
                category: 10,
                expires_at_ms: 30_000,
            }),
        };
        query.flat_map(&nonlocal_person).unwrap();
        assert!(query.flat_map(&nonlocal_auction).unwrap().is_empty());
    }
}
