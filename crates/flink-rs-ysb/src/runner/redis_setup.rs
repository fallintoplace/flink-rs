// SPDX-License-Identifier: MIT OR Apache-2.0
//! Redis namespace creation and campaign lookup initialization.

use super::*;

pub(super) fn create_redis_namespace() -> Result<String, YsbRunError> {
    let timestamp = unix_time_ms()?;
    let sequence = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
    Ok(format!(
        "ysb:run:{timestamp}:{}:{sequence}",
        std::process::id()
    ))
}

pub(super) fn prepare_redis_campaign_table(
    client: &redis::Client,
    namespace: &str,
    campaigns: &HashMap<String, String>,
) -> Result<(), YsbRunError> {
    let mut connection = client
        .get_connection()
        .map_err(|error| YsbRunError::Redis(error.to_string()))?;
    let mut pipeline = redis::pipe();
    for (ad_id, campaign_id) in campaigns {
        pipeline
            .cmd("SET")
            .arg(format!("{namespace}:campaign:{ad_id}"))
            .arg(campaign_id)
            .arg("EX")
            .arg(REDIS_KEY_TTL_SECONDS)
            .ignore();
    }
    pipeline
        .query::<()>(&mut connection)
        .map_err(|error| YsbRunError::Redis(error.to_string()))
}

pub(super) fn unix_time_ms() -> Result<i64, YsbRunError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| YsbRunError::Clock(error.to_string()))?;
    i64::try_from(duration.as_millis())
        .map_err(|_| YsbRunError::Clock("timestamp exceeds i64".to_owned()))
}
