//! What a node tells another one of its pool about the keepers: whether a new segment would find what it needs.
//!
//! [`NodeProbe`] asks the pool's log ([`LogHealth`]) at most once a minute ([`pace`]). The probe writes nothing, so it
//! places no segment and holds no lease, and it can't prove that the next write succeeds. It says that enough keepers of a
//! quorum of zones answered, that the head store answered, and that every copy of the key home did.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_w49_step;

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::WriteReadiness;
use bijection_effects::Monotonic;
use rtdb_effects::HeldSince;
use rtdb_log::served::LogDomain;
use rtdb_served::served::Revocations;
use rtdb_value::error::{Anomaly, Result};
use pace::{LastProbe, Reply, reply};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pace;

/// Whether the pool's log would take a new segment now. The log adapter answers it from Logkeeper's own health probe.
#[async_trait::async_trait]
pub trait LogHealth: Send + Sync {
    async fn readiness(&self) -> WriteReadiness;
}

/// How long a probe may take. Longer counts as a failed one.
const PROBE_WITHIN: Duration = Duration::from_secs(20);

/// The last probe, and whether it is known that all three parts answered.
type Probed = (HeldSince, bool);

/// Monitor Object: what this node answers when another one of its pool asks whether a new segment would find what it needs.
pub struct NodeProbe {
    log: Arc<dyn LogHealth>,
    served: Arc<Revocations<LogDomain>>,
    clock: Arc<dyn Monotonic>,
    last: parking_lot::Mutex<Option<Probed>>,
    turn: tokio::sync::Mutex<()>,
}

impl NodeProbe {
    /// `log` is the node's one client, and `served` its own served log. The probe only looks whether that one works.
    pub fn new(log: Arc<dyn LogHealth>, served: Arc<Revocations<LogDomain>>, clock: Arc<dyn Monotonic>) -> Self {
        Self { log, served, clock, last: parking_lot::Mutex::default(), turn: tokio::sync::Mutex::new(()) }
    }

    /// How long ago the probe began that shows that the pool's keepers, its head store and its key home answer. An error is
    /// no such word: the probe failed, or this node's own served log doesn't work.
    pub async fn ask(&self) -> Result<Duration> {
        // One question at a time asks the keepers, and those that waited get its answer.
        let _turn = self.turn.lock().await;
        let last = *self.last.lock();
        let seen = last.map(|(began, answered)| LastProbe {
            age: probe_step::millis(began.elapsed(self.clock.as_ref()).as_millis()), answered,
        });
        match reply(self.served.works(), seen) {
            Reply::Refuse => return Err(no_word("The asked node's own served log does not work")),
            Reply::Repeat { answered } => return probe_step::repeat(answered, last)
                .map(|(began, _)| began.elapsed(self.clock.as_ref()))
                .ok_or_else(|| no_word("The last probe of the keepers failed")),
            Reply::Probe => {}
        }
        let began = HeldSince::now(self.clock.as_ref());
        // Noted before the probe, so one whose question is cut off counts as failed and is not tried again at once.
        *self.last.lock() = Some(probe_step::started(began));
        let readiness = bijection_effects::within(self.clock.as_ref(), PROBE_WITHIN, self.log.readiness()).await
            .ok_or_else(|| no_word("The probe of the keepers took too long"))?;
        if let Some(why) = unready(&readiness) {
            tracing::warn!(keepers = ?readiness.keepers, heads = ?readiness.heads, keys = ?readiness.keys, "{why}");
            return Err(no_word(why));
        }
        *self.last.lock() = Some(probe_step::confirmed(began));
        Ok(began.elapsed(self.clock.as_ref()))
    }
}

/// The first part that a new segment would miss.
fn unready(readiness: &WriteReadiness) -> Option<&'static str> {
    use probe_w49_step::{Missing, first_missing};
    first_missing(readiness.keepers.is_ok(), readiness.heads.is_ok(), readiness.keys.is_ok()).map(|part| match part {
        Missing::Keepers => "Too few keepers answered for a new segment",
        Missing::Heads => "The store of the logs' heads did not answer",
        Missing::Keys => "A copy of the key home did not answer",
    })
}

fn no_word(why: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, why)
}


/// What the asked node said.
pub enum Word {
    /// The keepers took a segment. Its roll began this long before the answer.
    Took(Duration),
    /// It refused, did not answer, or said something else.
    None,
    /// The pool has no such node.
    Nobody,
}

/// Ask one of the pool's other writers whether its keepers accepted a segment.
#[async_trait::async_trait]
pub trait PeerProbes: Send + Sync {
    async fn ask(&self, nth: u8) -> Word;
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::Refusal;

    use super::*;

    #[test]
    fn a_node_is_ready_only_if_all_three_parts_answered() {
        let ready = WriteReadiness { keepers: Ok(()), heads: Ok(()), keys: Ok(()) };
        assert_eq!(unready(&ready), None);
        let silent = Err(Refusal::Transient);
        for missing in [
            WriteReadiness { keepers: silent, ..ready }, WriteReadiness { heads: silent, ..ready }, WriteReadiness { keys: silent, ..ready },
        ] {
            assert!(unready(&missing).is_some());
        }
    }

    #[test]
    fn a_probe_reports_the_first_missing_part() {
        let mut probe = WriteReadiness {
            keepers: Err(Refusal::Transient), heads: Err(Refusal::Transient), keys: Err(Refusal::Transient),
        };
        assert_eq!(unready(&probe), Some("Too few keepers answered for a new segment"));
        probe.keepers = Ok(());
        assert_eq!(unready(&probe), Some("The store of the logs' heads did not answer"));
        probe.heads = Ok(());
        assert_eq!(unready(&probe), Some("A copy of the key home did not answer"));
    }
}
