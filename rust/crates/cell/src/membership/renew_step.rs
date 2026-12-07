//! Pure Verus-verifiable membership renewal planning and transition step functions (Pass C4).
//!
//! Self-contained module with no async or store types.

/// Store-free mirror of `PresenceState` for Verus-verifiable pure transition steps (Pass C4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewState<T> {
    Starting,
    Active { tag: T, expires_at_millis: i64 },
    Lapsed { since_millis: i64, last_tag: Option<T> },
    Displaced,
}

/// Disambiguated outcome of one conditional member write attempt (no async, no store types).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RenewWriteOutcome<T> {
    /// Conditional write applied, yielding the new observed tag and expiry.
    Applied { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT record belonging to this same node and process
    /// instance (e.g. a prior renewal's CAS applied while its reply was lost) -> adopt its tag
    /// without displacing.
    ConflictOwnPresent { tag: T, expires_at_millis: i64 },
    /// Conflict readback observed a PRESENT foreign record -> terminal displacement.
    ConflictForeignPresent,
    /// Conflict readback observed an ABSENT record (our expired record was deleted) -> lapsed,
    /// clearing `last_tag` so the next attempt rejoins via Absent-CAS without draining.
    ConflictAbsent,
    /// Transient transport/store failure during write or readback -> never displaces.
    TransportError,
}

/// Pure planning step for `MembershipAgent::renew_once` (no async, no store types; Pass C4).
///
/// Returns `None` when already terminally [`RenewState::Displaced`]; otherwise returns the
/// expected conditional tag (`None` for Absent-CAS) and any prior advertisement expiry.
pub fn plan_renew<T: Clone>(state: &RenewState<T>) -> Option<(Option<T>, Option<i64>)> {
    match state {
        RenewState::Displaced => None,
        RenewState::Starting => Some((None, None)),
        RenewState::Active { tag, expires_at_millis } => {
            Some((Some(tag.clone()), Some(*expires_at_millis)))
        }
        RenewState::Lapsed { last_tag, since_millis } => Some((last_tag.clone(), Some(*since_millis))),
    }
}

/// Pure transition step for `MembershipAgent::renew_once` (no async, no store types; Pass C4).
pub fn renew_step<T: Clone>(
    current: &RenewState<T>,
    now_millis: i64,
    prior_expiry: Option<i64>,
    outcome: RenewWriteOutcome<T>,
) -> RenewState<T> {
    if matches!(current, RenewState::Displaced) {
        return RenewState::Displaced;
    }
    match outcome {
        RenewWriteOutcome::Applied { tag, expires_at_millis } => {
            RenewState::Active { tag, expires_at_millis }
        }
        RenewWriteOutcome::ConflictOwnPresent { tag, expires_at_millis } => {
            if now_millis >= expires_at_millis {
                let since_millis = match current {
                    RenewState::Lapsed { since_millis, .. } => *since_millis,
                    _ => expires_at_millis,
                };
                RenewState::Lapsed { since_millis, last_tag: Some(tag) }
            } else {
                RenewState::Active { tag, expires_at_millis }
            }
        }
        RenewWriteOutcome::ConflictForeignPresent => RenewState::Displaced,
        RenewWriteOutcome::ConflictAbsent => {
            let since_millis = match current {
                RenewState::Lapsed { since_millis, .. } => *since_millis,
                _ => prior_expiry.unwrap_or(now_millis),
            };
            RenewState::Lapsed { since_millis, last_tag: None }
        }
        RenewWriteOutcome::TransportError => match current {
            RenewState::Lapsed { since_millis, last_tag } => {
                RenewState::Lapsed { since_millis: *since_millis, last_tag: last_tag.clone() }
            }
            _ if matches!(prior_expiry, Some(e) if now_millis >= e) => {
                let last_tag = match current {
                    RenewState::Active { tag, .. } => Some(tag.clone()),
                    _ => None,
                };
                RenewState::Lapsed { since_millis: prior_expiry.unwrap_or(now_millis), last_tag }
            }
            other => other.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pure_renew_step_distinguishes_own_absent_and_foreign_conflicts() {
        let active = RenewState::Active { tag: "t1", expires_at_millis: 100 };
        assert_eq!(plan_renew(&active), Some((Some("t1"), Some(100))));
        assert_eq!(plan_renew(&RenewState::<&str>::Displaced), None);

        let lapsed = renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictAbsent);
        assert_eq!(lapsed, RenewState::Lapsed { since_millis: 100, last_tag: None });
        assert_eq!(plan_renew(&lapsed), Some((None, Some(100))));

        assert_eq!(
            renew_step(&active, 120, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );
        assert_eq!(
            renew_step(&lapsed, 125, Some(100), RenewWriteOutcome::ConflictForeignPresent),
            RenewState::Displaced,
        );

        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::TransportError),
            active,
        );
        assert_eq!(
            renew_step(&active, 100, Some(100), RenewWriteOutcome::TransportError),
            RenewState::Lapsed { since_millis: 100, last_tag: Some("t1") },
        );

        assert_eq!(
            renew_step(&active, 50, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Active { tag: "t2", expires_at_millis: 150 },
        );
        assert_eq!(
            renew_step(&active, 200, Some(100), RenewWriteOutcome::ConflictOwnPresent { tag: "t2", expires_at_millis: 150 }),
            RenewState::Lapsed { since_millis: 150, last_tag: Some("t2") },
        );
    }
}
