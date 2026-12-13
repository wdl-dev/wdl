use std::str::FromStr;

use croner::Cron;
use jiff::{Timestamp, tz::TimeZone};

use crate::{SchedulerError, SchedulerResult};

pub(crate) fn slot_ms_for(ms: i64) -> i64 {
    ms - ms.rem_euclid(60_000)
}

pub(crate) fn slot_key(slot_ms: i64) -> String {
    format!("cron-slot:{slot_ms}")
}

pub(crate) fn slot_expire_at(slot_ms: i64) -> i64 {
    slot_ms.div_euclid(1000) + 600
}

pub(crate) fn wait_ms_until_next_slot(now_ms: i64) -> u64 {
    (slot_ms_for(now_ms) + 60_000 - now_ms).max(1) as u64
}

pub(crate) fn lease_key(slot_ms: i64, reference: &str) -> String {
    format!("cron-lease:{slot_ms}:{reference}")
}

pub(super) struct CronSchedule {
    expression: Cron,
    timezone: TimeZone,
}

impl CronSchedule {
    pub(super) fn parse(cron: &str, timezone: &str) -> SchedulerResult<Self> {
        let expression =
            Cron::from_str(cron).map_err(|err| SchedulerError::internal_error(err.to_string()))?;
        let timezone = TimeZone::get(timezone)
            .map_err(|_| SchedulerError::internal_error(format!("invalid timezone {timezone}")))?;
        Ok(Self {
            expression,
            timezone,
        })
    }

    pub(super) fn next_fire_ms(&self, after_ms: i64) -> SchedulerResult<i64> {
        let local = Timestamp::from_millisecond(after_ms)
            .map_err(|_| SchedulerError::internal_error(format!("invalid timestamp {after_ms}")))?
            .to_zoned_datetime(self.timezone.clone());
        let next = self
            .expression
            .find_next_occurrence(&local, false)
            .map_err(|err| SchedulerError::internal_error(err.to_string()))?;
        Ok(next.timestamp().as_millisecond())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cron::reference::ref_for;
    use crate::test_fixtures::scheduler_projection_contract;

    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct CronParityCase {
        id: String,
        cron: String,
        timezone: String,
        after_ms: i64,
        next_ms: Option<i64>,
    }

    #[test]
    fn cron_key_builders_compose_scheduler_keys() {
        let fixture = scheduler_projection_contract();
        assert_eq!(slot_key(fixture.cron.slot_ms), fixture.cron.slot_key);
        assert_eq!(
            slot_expire_at(fixture.cron.slot_ms),
            fixture.cron.slot_expire_at
        );
        let reference = ref_for("demo", "hello", "abc123", 7);
        assert_eq!(
            lease_key(1_710_000_000_000, &reference),
            "cron-lease:1710000000000:demo:hello:abc123:7"
        );
    }

    #[test]
    fn cron_wall_clock_waits_for_the_next_minute_boundary() {
        assert_eq!(wait_ms_until_next_slot(1_710_000_000_000), 60_000);
        assert_eq!(wait_ms_until_next_slot(1_710_000_000_001), 59_999);
        assert_eq!(wait_ms_until_next_slot(1_710_000_059_999), 1);
    }

    #[test]
    fn next_fire_handles_timezone() {
        let after = Timestamp::from_str("2026-01-01T00:00:00Z")
            .unwrap()
            .as_millisecond();
        let schedule = CronSchedule::parse("0 9 * * *", "Asia/Shanghai").unwrap();
        let next = schedule.next_fire_ms(after).unwrap();
        let next_utc = Timestamp::from_millisecond(next)
            .unwrap()
            .to_zoned_datetime(TimeZone::UTC);
        assert_eq!(next_utc.hour(), 1);
    }

    #[test]
    fn next_fire_rejects_invalid_timezone_and_timestamp() {
        assert!(CronSchedule::parse("* * * * *", "Not/AZone").is_err());
        let schedule = CronSchedule::parse("* * * * *", "UTC").unwrap();
        assert!(schedule.next_fire_ms(i64::MAX).is_err());
        assert!(schedule.next_fire_ms(i64::MIN).is_err());
    }

    #[test]
    fn control_timezones_match_jiff() {
        let mut names: Vec<_> = jiff::tz::db()
            .available()
            .map(|name| name.as_str().to_ascii_lowercase())
            .collect();
        names.sort_unstable();
        let module = format!(
            "// Generated from Scheduler's bundled Jiff database; see control_timezones_match_jiff.\nexport default new Set({});",
            serde_json::to_string_pretty(&names).unwrap()
        );
        assert!(
            include_str!("../../../../shared/cron-timezones.js").trim_end() == module,
            "Refresh shared/cron-timezones.js with the following module:\n{module}"
        );
    }

    #[test]
    fn next_fire_matches_shared_js_rust_parity_fixture() {
        let cases: Vec<CronParityCase> =
            serde_json::from_str(include_str!("../../../../tests/fixtures/cron-parity.json"))
                .expect("cron parity fixture must parse");
        for case in cases {
            let schedule = CronSchedule::parse(&case.cron, &case.timezone);
            if let Some(expected) = case.next_ms {
                assert_eq!(
                    schedule.unwrap().next_fire_ms(case.after_ms).unwrap(),
                    expected,
                    "{}",
                    case.id
                );
            } else {
                assert!(schedule.is_err(), "{} should fail to parse", case.id);
            }
        }
    }
}
