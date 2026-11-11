// SPDX-License-Identifier: MIT OR Apache-2.0
//! Yahoo advertising workload operators.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, DataStream, RichFlatMapFunction, TriggerContext, TriggerResult,
    TumblingEventTimeWindows, WindowTrigger,
};

use crate::model::{
    AdProjection, CampaignWindowAccumulator, CampaignWindowCount, EnrichedAdView, RawAdEvent,
};
use crate::{YsbConfig, YsbRunError};

pub(crate) struct PipelineCounters {
    pub(crate) view_events: Arc<AtomicU64>,
    pub(crate) campaign_hits: Arc<AtomicU64>,
    pub(crate) campaign_misses: Arc<AtomicU64>,
}

impl PipelineCounters {
    pub(crate) fn new() -> Self {
        Self {
            view_events: Arc::new(AtomicU64::new(0)),
            campaign_hits: Arc::new(AtomicU64::new(0)),
            campaign_misses: Arc::new(AtomicU64::new(0)),
        }
    }
}

pub(crate) fn build_query(
    input: DataStream<String>,
    config: &YsbConfig,
    campaigns: Arc<HashMap<String, String>>,
    redis_client: Option<redis::Client>,
    redis_namespace: Option<String>,
    counters: &PipelineCounters,
) -> Result<DataStream<CampaignWindowCount>, YsbRunError> {
    let views = input
        .try_map(|raw| parse_event(raw))
        .filter({
            let view_events = Arc::clone(&counters.view_events);
            move |event| {
                if event.event_type == "view" {
                    view_events.fetch_add(1, Ordering::Relaxed);
                    true
                } else {
                    false
                }
            }
        })
        .map(|event| AdProjection {
            ad_id: event.ad_id.clone(),
            event_time_ms: event.event_time_ms,
        });

    let redis_lookup_key_prefix = redis_namespace
        .as_deref()
        .map(|namespace| format!("{namespace}:campaign:"));
    let campaign_hits = Arc::clone(&counters.campaign_hits);
    let campaign_misses = Arc::clone(&counters.campaign_misses);
    let enriched = views.flat_map_rich::<EnrichedAdView, _, _>(move || CampaignLookup {
        campaigns: Arc::clone(&campaigns),
        redis_client: redis_client.clone(),
        redis_lookup_key_prefix: redis_lookup_key_prefix.clone(),
        connection: None,
        cache: HashMap::new(),
        hits: Arc::clone(&campaign_hits),
        misses: Arc::clone(&campaign_misses),
    });

    let window = TumblingEventTimeWindows::new(config.window_size_ms, 0)
        .map_err(|error| YsbRunError::InvalidConfig(error.to_string()))?;
    let lateness =
        Duration::from_millis(u64::try_from(config.allowed_lateness_ms).map_err(|_| {
            YsbRunError::InvalidConfig("allowed lateness must be non-negative".to_owned())
        })?);
    let windowed = enriched
        .key_by(|event| event.campaign_id.clone())
        .window(window)
        .allowed_lateness(lateness)
        .map_err(|error| YsbRunError::InvalidConfig(error.to_string()))?
        .trigger(YsbEarlyUpdateTrigger {
            update_interval_ms: config.early_update_interval_ms,
        })
        .map_err(|error| YsbRunError::InvalidConfig(error.to_string()))?;

    Ok(windowed.aggregate(CampaignWindowCountFunction))
}

fn parse_event(raw: &str) -> Result<ParsedAdEvent, String> {
    let event: RawAdEvent = serde_json::from_str(raw).map_err(|error| error.to_string())?;
    let event_time_ms = event
        .event_time
        .parse::<i64>()
        .map_err(|error| format!("invalid YSB event_time {:?}: {error}", event.event_time))?;
    Ok(ParsedAdEvent {
        ad_id: event.ad_id,
        event_type: event.event_type,
        event_time_ms,
    })
}

struct ParsedAdEvent {
    ad_id: String,
    event_type: String,
    event_time_ms: i64,
}

struct CampaignLookup {
    campaigns: Arc<HashMap<String, String>>,
    redis_client: Option<redis::Client>,
    redis_lookup_key_prefix: Option<String>,
    connection: Option<redis::Connection>,
    cache: HashMap<String, String>,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
}

impl RichFlatMapFunction<AdProjection, EnrichedAdView> for CampaignLookup {
    fn open(&mut self) -> Result<(), String> {
        let Some(client) = self.redis_client.as_ref() else {
            return Ok(());
        };
        self.connection = Some(client.get_connection().map_err(|error| error.to_string())?);
        Ok(())
    }

    fn flat_map(&mut self, event: &AdProjection) -> Result<Vec<EnrichedAdView>, String> {
        let campaign = if let Some(campaign) = self.cache.get(&event.ad_id) {
            Some(campaign.clone())
        } else if let Some(connection) = self.connection.as_mut() {
            let prefix = self
                .redis_lookup_key_prefix
                .as_deref()
                .ok_or_else(|| "Redis campaign lookup has no key prefix".to_owned())?;
            let key = format!("{prefix}{}", event.ad_id);
            let campaign: Option<String> = redis::cmd("GET")
                .arg(key)
                .query(connection)
                .map_err(|error| error.to_string())?;
            if let Some(campaign) = campaign.as_ref() {
                self.cache.insert(event.ad_id.clone(), campaign.clone());
            }
            campaign
        } else {
            let campaign = self.campaigns.get(&event.ad_id).cloned();
            if let Some(campaign) = campaign.as_ref() {
                self.cache.insert(event.ad_id.clone(), campaign.clone());
            }
            campaign
        };

        let Some(campaign_id) = campaign else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return Ok(Vec::new());
        };
        self.hits.fetch_add(1, Ordering::Relaxed);
        Ok(vec![EnrichedAdView {
            campaign_id,
            event_time_ms: event.event_time_ms,
        }])
    }

    fn close(&mut self) -> Result<(), String> {
        self.connection = None;
        Ok(())
    }
}

struct CampaignWindowCountFunction;

impl AggregateFunction<EnrichedAdView, CampaignWindowAccumulator, CampaignWindowCount>
    for CampaignWindowCountFunction
{
    fn create_accumulator(&self) -> CampaignWindowAccumulator {
        CampaignWindowAccumulator::default()
    }

    fn add(
        &self,
        value: &EnrichedAdView,
        mut accumulator: CampaignWindowAccumulator,
    ) -> CampaignWindowAccumulator {
        accumulator.campaign_id = Some(value.campaign_id.clone());
        accumulator.count += 1;
        accumulator.latest_event_time_ms = Some(
            accumulator
                .latest_event_time_ms
                .map_or(value.event_time_ms, |timestamp| {
                    timestamp.max(value.event_time_ms)
                }),
        );
        accumulator
    }

    fn get_result(&self, accumulator: &CampaignWindowAccumulator) -> CampaignWindowCount {
        CampaignWindowCount {
            campaign_id: accumulator
                .campaign_id
                .clone()
                .expect("a fired campaign window has a campaign id"),
            count: accumulator.count,
            latest_event_time_ms: accumulator
                .latest_event_time_ms
                .expect("a fired campaign window has an event timestamp"),
        }
    }

    fn merge(
        &self,
        left: CampaignWindowAccumulator,
        right: CampaignWindowAccumulator,
    ) -> CampaignWindowAccumulator {
        CampaignWindowAccumulator {
            campaign_id: left.campaign_id.or(right.campaign_id),
            count: left.count + right.count,
            latest_event_time_ms: match (left.latest_event_time_ms, right.latest_event_time_ms) {
                (Some(left), Some(right)) => Some(left.max(right)),
                (left, right) => left.or(right),
            },
        }
    }
}

struct YsbEarlyUpdateTrigger {
    update_interval_ms: i64,
}

impl WindowTrigger<EnrichedAdView> for YsbEarlyUpdateTrigger {
    fn on_element(
        &self,
        _value: &EnrichedAdView,
        _timestamp: Option<i64>,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if window.max_timestamp() > context.current_watermark() {
            context.register_event_time_timer(window.max_timestamp());
        }

        if context
            .state::<Option<i64>>("ysb-next-update-timer")
            .map_err(|error| error.to_string())?
            .is_none()
        {
            let next_update = context
                .current_processing_time()
                .checked_add(self.update_interval_ms)
                .ok_or_else(|| "YSB update timer exceeds i64".to_owned())?;
            context.register_processing_time_timer(next_update);
            *context
                .state::<Option<i64>>("ysb-next-update-timer")
                .map_err(|error| error.to_string())? = Some(next_update);
        }

        Ok(if window.max_timestamp() <= context.current_watermark() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(match timestamp.cmp(&window.max_timestamp()) {
            std::cmp::Ordering::Equal => TriggerResult::Fire,
            std::cmp::Ordering::Greater => TriggerResult::FireAndPurge,
            std::cmp::Ordering::Less => TriggerResult::Continue,
        })
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        _window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let next_update = *context
            .state::<Option<i64>>("ysb-next-update-timer")
            .map_err(|error| error.to_string())?;
        let Some(next_update) = next_update else {
            return Ok(TriggerResult::Continue);
        };
        if timestamp < next_update {
            return Ok(TriggerResult::Continue);
        }

        let following_update = timestamp
            .checked_add(self.update_interval_ms)
            .ok_or_else(|| "YSB update timer exceeds i64".to_owned())?;
        context.register_processing_time_timer(following_update);
        *context
            .state::<Option<i64>>("ysb-next-update-timer")
            .map_err(|error| error.to_string())? = Some(following_update);
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        context.delete_event_time_timer(window.max_timestamp());
        if let Some(Some(timestamp)) = context.remove_state::<Option<i64>>("ysb-next-update-timer")
        {
            context.delete_processing_time_timer(timestamp);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord, Watermark};
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::parse_event;
    use super::{PipelineCounters, build_query};
    use crate::YsbConfig;
    use crate::runner::campaign_table;

    #[test]
    fn pipeline_counts_views_by_campaign_and_accepts_late_window_updates() {
        let config = YsbConfig {
            event_count: 0,
            window_size_ms: 10_000,
            early_update_interval_ms: 1,
            allowed_lateness_ms: 5_000,
            ..YsbConfig::default()
        };
        let environment = ExecutionEnvironment::new();
        let input = environment.from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-0", "view", 100),
                100,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-1", "click", 200),
                200,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-10", "view", 300),
                300,
            )),
            StreamElement::Watermark(Watermark::new(9_999)),
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-2", "view", 400),
                400,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                event("unknown-ad", "view", 500),
                500,
            )),
            StreamElement::Watermark(Watermark::new(14_999)),
            StreamElement::Watermark(Watermark::MAX),
        ]);
        let counters = PipelineCounters::new();
        let results = build_query(
            input,
            &config,
            Arc::new(campaign_table(100, 10).unwrap()),
            None,
            None,
            &counters,
        )
        .unwrap()
        .collect();

        environment.execute().unwrap();

        let results = results.values().unwrap();
        let by_campaign = results
            .iter()
            .map(|result| (result.campaign_id.as_str(), result.count))
            .collect::<HashMap<_, _>>();
        assert_eq!(by_campaign.get("campaign-0"), Some(&2));
        assert_eq!(by_campaign.get("campaign-1"), Some(&1));
        assert_eq!(by_campaign.values().sum::<u64>(), 3);
        assert_eq!(
            counters
                .view_events
                .load(std::sync::atomic::Ordering::Relaxed),
            4
        );
        assert_eq!(
            counters
                .campaign_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            3
        );
        assert_eq!(
            counters
                .campaign_misses
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn pipeline_drops_events_after_the_allowed_lateness_cleanup_time() {
        let config = YsbConfig {
            event_count: 0,
            window_size_ms: 10_000,
            early_update_interval_ms: 1,
            allowed_lateness_ms: 1_000,
            ..YsbConfig::default()
        };
        let environment = ExecutionEnvironment::new();
        let input = environment.from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-0", "view", 100),
                100,
            )),
            StreamElement::Watermark(Watermark::new(11_000)),
            StreamElement::Record(StreamRecord::with_timestamp(
                event("ad-1", "view", 200),
                200,
            )),
            StreamElement::Watermark(Watermark::MAX),
        ]);
        let counters = PipelineCounters::new();
        let results = build_query(
            input,
            &config,
            Arc::new(campaign_table(100, 10).unwrap()),
            None,
            None,
            &counters,
        )
        .unwrap()
        .collect();

        environment.execute().unwrap();

        let results = results.values().unwrap();
        assert!(!results.is_empty());
        assert!(results.iter().all(|record| record.count == 1));
        assert_eq!(
            counters
                .campaign_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
    }

    #[test]
    fn empty_input_emits_no_campaign_windows() {
        let config = YsbConfig {
            event_count: 0,
            early_update_interval_ms: 1,
            ..YsbConfig::default()
        };
        let environment = ExecutionEnvironment::new();
        let input = environment.from_elements([StreamElement::Watermark(Watermark::MAX)]);
        let output = build_query(
            input,
            &config,
            Arc::new(campaign_table(100, 10).unwrap()),
            None,
            None,
            &PipelineCounters::new(),
        )
        .unwrap()
        .collect();

        environment.execute().unwrap();

        assert!(output.values().unwrap().is_empty());
    }

    #[test]
    fn parser_rejects_invalid_json_and_non_numeric_event_time() {
        assert!(parse_event("not-json").is_err());
        assert!(parse_event(r#"{"ad_id":"ad-0","event_type":"view","event_time":"now"}"#).is_err());
    }

    fn event(ad_id: &str, event_type: &str, timestamp: i64) -> String {
        format!(
            "{{\"user_id\":\"user-0\",\"page_id\":\"page-0\",\
             \"ad_id\":\"{ad_id}\",\"ad_type\":\"banner78\",\
             \"event_type\":\"{event_type}\",\"event_time\":\"{timestamp}\",\
             \"ip_address\":\"1.2.3.4\"}}"
        )
    }
}
