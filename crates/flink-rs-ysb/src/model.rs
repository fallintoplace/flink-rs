// SPDX-License-Identifier: MIT OR Apache-2.0
//! YSB event and aggregation records.

use serde::Deserialize;

#[derive(Deserialize)]
pub(crate) struct RawAdEvent {
    pub(crate) ad_id: String,
    pub(crate) event_type: String,
    pub(crate) event_time: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AdProjection {
    pub(crate) ad_id: String,
    pub(crate) event_time_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EnrichedAdView {
    pub(crate) campaign_id: String,
    pub(crate) event_time_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CampaignWindowCount {
    pub(crate) campaign_id: String,
    pub(crate) count: u64,
    pub(crate) latest_event_time_ms: i64,
}

#[derive(Default)]
pub(crate) struct CampaignWindowAccumulator {
    pub(crate) campaign_id: Option<String>,
    pub(crate) count: u64,
    pub(crate) latest_event_time_ms: Option<i64>,
}
