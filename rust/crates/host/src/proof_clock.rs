//! The clock by which this node judges capabilities, raised to the time of the keepers.
use std::sync::Arc;

use bijection_effects::Monotonic;
use rtdb_auth::policy_cache::CredentialClock;

use crate::keeper_time::KeeperTime;

pub(crate) fn of(monotonic: &Arc<dyn Monotonic>, time: &Arc<KeeperTime>) -> Arc<CredentialClock> {
    Arc::new(CredentialClock::witnessed(Arc::clone(monotonic), Arc::clone(time) as _))
}
