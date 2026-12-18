//! Shared maintenance decisions; callers own execution and leases.
use std::{collections::BTreeMap, time::Duration};

use crate::{MaintenanceKind, MaintenanceState, Timestamp};

/// Triggers for one explicitly configured maintenance kind.
///
/// ```
/// use std::time::Duration;
///
/// use moraine::{
///     MaintenanceDue, MaintenanceKind, MaintenancePolicy, MaintenanceState, Timestamp,
/// };
/// let policy = MaintenancePolicy {
///     after_snapshots: Some(256),
///     interval: Some(Duration::from_hours(6)),
/// };
/// assert_eq!(
///     policy.due(
///         &MaintenanceState::default(),
///         MaintenanceKind::Routine,
///         "cleanup-v1",
///         Timestamp::now()
///     ),
///     Some(MaintenanceDue::NoSuccess)
/// );
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenancePolicy {
    /// Run after this many new snapshots. Zero and `None` disable this trigger.
    pub after_snapshots: Option<u64>,
    /// Recheck retention and pending work even when no new snapshots arrive.
    pub interval: Option<Duration>,
}

/// Why a configured maintenance pass is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceDue {
    /// No successful pass has certified this kind.
    NoSuccess,
    /// The last success used a different pass definition.
    DefinitionChanged,
    /// Enough new catalog snapshots have arrived.
    Snapshots,
    /// The interval elapsed and the last pass left work.
    PendingWork,
    /// The interval elapsed; age-dependent work must be checked again.
    Periodic,
}

/// Delay after the first scheduled start that no success followed; it
/// doubles with each further one.
const FIRST_RETRY_DELAY: Duration = Duration::from_mins(1);

/// Longest retry delay of a policy without an interval.
const MAX_RETRY_DELAY: Duration = Duration::from_hours(1);

impl MaintenancePolicy {
    /// Decides from one catalog view. Refresh the view after obtaining
    /// execution ownership.
    ///
    /// A kind whose recorded scheduled starts have not been followed by a
    /// success waits [`retry_delay`](Self::retry_delay) after the latest
    /// one before it is due again, whatever triggers it.
    #[must_use]
    pub fn due(
        self,
        state: &MaintenanceState,
        kind: MaintenanceKind,
        definition: &str,
        now: Timestamp,
    ) -> Option<MaintenanceDue> {
        let due = self.trigger(state, kind, definition, now)?;
        let waiting = state.attempts.iter().any(|attempt| {
            attempt.kind == kind
                && attempt.definition == definition
                && elapsed(attempt.started_at, now) < self.retry_delay(attempt.unsuccessful)
        });
        (!waiting).then_some(due)
    }

    /// How long a kind waits after its latest scheduled start when
    /// `unsuccessful` starts have not been followed by a success: one
    /// minute, doubling per start, capped at the interval (an hour without
    /// one).
    #[must_use]
    pub fn retry_delay(self, unsuccessful: u32) -> Duration {
        let cap = self.interval.unwrap_or(MAX_RETRY_DELAY);
        let doublings = unsuccessful.saturating_sub(1).min(16);
        FIRST_RETRY_DELAY.saturating_mul(1 << doublings).min(cap)
    }

    fn trigger(
        self,
        state: &MaintenanceState,
        kind: MaintenanceKind,
        definition: &str,
        now: Timestamp,
    ) -> Option<MaintenanceDue> {
        if self.after_snapshots.is_none_or(|count| count == 0) && self.interval.is_none() {
            return None;
        }
        let Some(success) = state.progress.iter().find(|progress| progress.kind == kind) else {
            return Some(MaintenanceDue::NoSuccess);
        };
        if success.definition != definition {
            return Some(MaintenanceDue::DefinitionChanged);
        }
        let snapshots = state
            .head
            .snapshot_id
            .saturating_sub(success.boundary.snapshot_id);
        if self
            .after_snapshots
            .is_some_and(|count| count > 0 && snapshots >= count)
        {
            return Some(MaintenanceDue::Snapshots);
        }
        if self
            .interval
            .is_some_and(|interval| elapsed(success.completed_at, now) >= interval)
        {
            return Some(if success.work_pending {
                MaintenanceDue::PendingWork
            } else {
                MaintenanceDue::Periodic
            });
        }
        None
    }
}

/// Time from `then` to `now`; zero when `then` is in the future.
fn elapsed(then: Timestamp, now: Timestamp) -> Duration {
    Duration::from_micros(
        u64::try_from(now.as_micros().saturating_sub(then.as_micros())).unwrap_or(0),
    )
}

/// Identifies a pass by its sorted maintenance options and SQL literal values.
/// Equivalent literal spellings may conservatively produce different
/// definitions.
#[must_use]
pub fn maintenance_definition<'a>(options: impl IntoIterator<Item = (&'a str, &'a str)>) -> String {
    let options: BTreeMap<_, _> = options
        .into_iter()
        .filter_map(|(name, value)| {
            let name = name.to_ascii_lowercase();
            let name = name.strip_prefix("meta_").unwrap_or(&name);
            if !name.starts_with("maintenance_")
                || matches!(
                    name,
                    "maintenance_interval"
                        | "maintenance_kind"
                        | "maintenance_after_snapshots"
                        | "maintenance_progress"
                )
            {
                return None;
            }
            Some((name.to_owned(), value.trim()))
        })
        .collect();
    let mut definition = String::from("maintenance-v1;");
    for (name, value) in options {
        use std::fmt::Write;
        // Writing to a String cannot fail.
        let _ = write!(definition, "{}:{name}{}:{value}", name.len(), value.len());
    }
    definition
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definitions_ignore_order_case_and_runner_settings_but_preserve_retention() {
        let first = maintenance_definition([
            ("META_MAINTENANCE_CLEANUP_OLD_FILES", "true"),
            ("maintenance_interval", "10"),
        ]);
        assert_eq!(
            first,
            maintenance_definition([("maintenance_cleanup_old_files", "true")])
        );
        assert_ne!(
            first,
            maintenance_definition([("maintenance_cleanup_old_files", "false")])
        );
    }
}
