//! RPCs whose refusal effects use the shared verb policy.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ingress_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table;

pub use table::Verb;

/// Wire methods only. Individual lifecycle actions retain their internal refusal policy.
macro_rules! verbs {
    ($($name:ident),+ $(,)?) => {
        impl Verb {
            pub(crate) fn from_method(method: &str) -> Option<Self> {
                match method { $(stringify!($name) => Some(Self::$name),)+ _ => None }
            }
        }

        #[cfg(test)]
        impl Verb {
            pub(super) const ALL: &[Self] = &[$(Self::$name),+];

            pub(super) const METHODS: &[(&str, Self)] = &[$((stringify!($name), Self::$name)),+];
        }
    };
}

verbs! {
    Query,
    Transact,
    TxStatus,
    Changes,
    AdvanceRetentionFloor,
    Capabilities,
    DatabaseStatus,
    FeedPosition,
    PoolWatch,
    Route,
    RetirePool,
    RouteChanges,
    RouteSnapshot,
    PoolEnvelope,
    CreateDatabase,
    DeleteDatabase,
    ForkDatabase,
    RestoreDatabase,
    SuspendDatabase,
    ResumeDatabase,
}

impl Verb {
    /// The verb of a gRPC path, by its method name.
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        let start = ingress_step::method_start(path.as_bytes())?;
        Self::from_method(path.get(start..)?)
    }

    /// Whether this verb orders a write under the caller's retry key. The effect of its refusal covers every attempt
    /// under that key, so only a writer that compared the key's receipt can answer NOT_APPLIED.
    pub fn is_keyed_write(self) -> bool { table::is_keyed_write(self) }

    /// Whether this verb is a lifecycle order that its caller repeats.
    pub fn is_order(self) -> bool { table::is_order(self) }

    /// Whether a refusal of this verb leaves an earlier attempt at the order open, unless the order is `settled`.
    pub(crate) fn order_is_open(self, settled: bool) -> bool { table::order_is_open(self, settled) }

    /// Whether a refusal of this verb speaks of every attempt at the same write or order.
    pub fn is_repeatable(self) -> bool { table::is_repeatable(self) }

    pub(crate) fn needs_scan_permit(self) -> bool { table::needs_scan_permit(self) }

    /// Whether this verb can mutate durable state.
    pub fn is_mutating(self) -> bool { table::is_mutating(self) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_query_programs_hold_scan_capacity() {
        for &verb in Verb::ALL {
            assert_eq!(verb.needs_scan_permit(), verb == Verb::Query);
        }
    }

    #[test]
    fn every_refusal_verb_round_trips_only_as_a_complete_method() {
        for &(method, verb) in Verb::METHODS {
            assert_eq!(Verb::from_path(&format!("/服务/sub/{method}")), Some(verb));
            assert_eq!(Verb::from_path(&format!("/{method}")), Some(verb));
            assert_eq!(Verb::from_path(method), None);
            assert_eq!(Verb::from_path(&format!("/{method}/")), None);
            assert_eq!(Verb::from_path(&format!("/{method}.extra")), None);
        }
        assert_eq!(Verb::from_path(""), None);
        assert_eq!(Verb::from_path("/Transact/Query"), Some(Verb::Query));
    }
}
