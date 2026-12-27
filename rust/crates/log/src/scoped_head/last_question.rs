//! The last question to the members of a segment that a declared loss gives up.
//!
//! A declared loss can end the log at the recorded end of the segment before the lost one, without a root. The cell proves that
//! segment unreadable before it sends the seal, because the order of the End holds the proof. But Logkeeper then waits out the
//! lease of the lost writer inside the seal, and a member can come back in that time. Only the put of the head comes after
//! that wait. So the put proves it once more, right before its conditional write.
//!
//! Nothing but a second proof lets the End pass: silence of a member that answered before, or of the key home, refuses it, and
//! nothing was written. A member that comes back between its answer and the write is not seen. No order of a question
//! and a write in two places closes that.

use super::register::Unwritten;
use super::*;
use crate::{database_scope::DatabaseLog, lost_end::LossRecord, unread::UndecidedOn};

#[path = "last_question_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod last_question_w50_step;
use last_question_w50_step::Answer;

struct Asker {
    id: u64,
    key: String,
    /// It holds the port to the keepers, which the registers do not.
    log: DatabaseLog,
    refused: Option<Cause>,
}

/// The logs whose loss is on its way to the register. A node has few of them at a time.
#[derive(Default)]
pub(super) struct Askers {
    next: u64,
    entries: Vec<Asker>,
}

/// The log stays bound no longer than its seal runs.
#[must_use = "The register refuses an End without a root once this is dropped"]
pub(crate) struct LastQuestion<'a> {
    registers: &'a ScopedHeadRegisters,
    id: u64,
}

impl Drop for LastQuestion<'_> {
    fn drop(&mut self) { self.registers.asking().entries.retain(|asker| asker.id != self.id); }
}

impl LastQuestion<'_> {
    /// What `sealed` was, with the reason of the register where it refused. Logkeeper hands on only that nothing was written.
    pub(crate) fn settle(self, sealed: WriteResult<Sealed>) -> WriteResult<Sealed> {
        let refused = self.registers.asking().entries.iter().find(|asker| asker.id == self.id).and_then(|asker| asker.refused.clone());
        match (sealed, refused) {
            (Err(WriteFailure::Definite(_)), Some(refusal)) => Err(refusal.into()),
            (sealed, _) => sealed,
        }
    }
}

impl ScopedHeadRegisters {
    fn asking(&self) -> std::sync::MutexGuard<'_, Askers> {
        self.askers.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Lets the End of `log` ask its keepers, as long as the answer is held.
    pub(crate) fn asks_last(&self, log: DatabaseLog) -> LastQuestion<'_> {
        let mut asking = self.asking();
        let id = asking.next;
        asking.next = id.wrapping_add(1);
        asking.entries.push(Asker { id, key: head_key(&log.log_ref()), log, refused: None });
        LastQuestion { registers: self, id }
    }

    /// Refuses `next` if it ends the log over `head` without a root, unless the segment that it gives up is proven unreadable
    /// now. Every refusal here is definite: nothing was written.
    pub(super) async fn ask_last(&self, key: &str, head: &HeadRecord, next: &HeadRecord) -> Result<(), Unwritten> {
        if next.head.unrooted_segment().is_none() { return Ok(()); }
        let asker = self.asking().entries.iter().find(|asker| asker.key == key).map(|asker| (asker.id, asker.log.clone()));
        let (Some((id, log)), Head::Open { genesis, .. }) = (asker, &head.head) else { return Err(Cause::InvalidBasis.into()) };
        let from = self.loss_start(&log, genesis, next).await?;
        let reply = log.account_replaced(genesis, from, &[]).await.map(|result| {
            result.map_err(|undecided| (undecided.waits == UndecidedOn::Copy, undecided.through))
        });
        let refusal = match last_question_w50_step::answer(reply) {
            Answer::Proven => return Ok(()),
            Answer::Needed(through) => Cause::Needed { through: Lsn(through) },
            Answer::Unreachable => Cause::Unreachable,
        };
        self.record_refusal(id, &refusal);
        Err(refusal.into())
    }

    async fn loss_start(
        &self, log: &DatabaseLog, genesis: &logkeeper_proto::SegmentGenesis, next: &HeadRecord,
    ) -> Result<Lsn, Unwritten> {
        let annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
        let Some(Control::Terminal { digest }) = annex.control else { return Err(Cause::Malformed.into()) };
        let order = self.evidence(&log.db, EvidenceKind::Terminal, digest).await?;
        let order: LossRecord = serde_json::from_slice(&order).map_err(|_| malformed())?;
        let from = genesis.replaced_end().and_then(|end| order.gives_up_from(&end)).ok_or(Cause::InvalidBasis)?;
        Ok(from)
    }

    fn record_refusal(&self, id: u64, refusal: &Cause) {
        if let Some(asker) = self.asking().entries.iter_mut().find(|asker| asker.id == id) { asker.refused = Some(refusal.clone()); }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use {logkeeper::LogConfig, logkeeper_testkit::MemoryRegisters};
    use {logkeeper_proto::{LossEvidence, StoreDestroyed}, logkeeper_contract::{Member, Record, Signer}};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

    use super::*;
    use crate::{
        RootBasis, keeper::{KeeperBoundary, LogTier, Placement}, log_address::{cluster, group_id},
        lost_end::{LostSegment, Survivor}, proven_root::RootedCheckpoint, succession::Successor, terminal::LogEnding,
    };

    const Q: Duration = Duration::from_millis(1000);

    /// The cell has its proof and sends the End. A member of the segment that it gives up comes back while Logkeeper waits out the
    /// lost writer's lease, so the End is not written. Once the member is gone again the same End stands.
    #[tokio::test(start_paused = true)]
    async fn a_member_that_comes_back_during_the_lease_wait_stops_the_end() {
        let scope = crate::memory::named("cell", "pool");
        let keepers = MemoryKeepers::new(9, 3, 1000).in_cluster(cluster(&scope.cell)).unwrap();
        let operator = Signer::from_seed(&[0x4f; 32]);
        let (registers, keys) = (Arc::new(MemoryRegisters::new()), Arc::new(MemorySegmentKeys::new()));
        let open = |placed: &[Member]| {
            let mut config = LogConfig::new(Q);
            config.operator_key = Some(operator.public_key());
            let tier = LogTier::new(
                KeeperBoundary::standard(
                    keepers.port([1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool)), Placement::Static(placed.to_vec()),
                ),
                registers.clone(), scope.cell.clone(), scope.pool.clone(), 1000, config, keepers.identities(), keys.clone(),
                crate::keeper::node_ports(&rtdb_effects::system::effects()),
            ).unwrap();
            let log = crate::PoolLog::new(tier.log().unwrap(), keepers.identities(), crate::CellLimits::TEST_DEFAULT, scope.clone())
                .with_scoped_heads(tier.scoped_heads()).database(Uuid::from_u128(75));
            (tier, log)
        };
        let all = keepers.members();
        let (_first_tier, first) = open(&all[..3]);
        let cold = first.create(Bytes::from_static(b"root")).await.unwrap();
        let Sealed::Hot { head, writer } = first.seal_hot_decided(&cold).await.unwrap() else { panic!("a hot seal") };
        writer.send(Lsn(1), vec![Record::new(Bytes::from_static(b"acknowledged"), [0; 32])]).unwrap().await.unwrap();
        drop(writer);
        tokio::time::sleep(Q * 3).await;
        let (_second_tier, second) = open(&all[3..]);
        let Sealed::Hot { head, writer } = second.seal_hot_decided(&head).await.unwrap() else { panic!("a hot seal") };
        drop(writer);
        tokio::time::sleep(Q * 2).await;

        let hot = head.value.segment().unwrap().genesis;
        let end = hot.replaced_end().unwrap();
        let replaced = end.genesis().members.clone();
        for member in &replaced {
            keepers.stop(member.keeper);
            second.attest_store_destroyed(&StoreDestroyed::sign(cluster(&scope.cell), member.keeper, member.store, &operator)).await.unwrap();
        }
        for member in &hot.members[..2] { keepers.stop(member.keeper); }
        let given_up = second.account_replaced(&hot, Lsn(1), &[]).await.unwrap().unwrap();
        let order = Bytes::from(serde_json::to_vec(&serde_json::json!({
            "predecessor": head.version.0, "segment": LostSegment::of(&hot),
            "survivor": Survivor::of(&RootBasis::Empty).unwrap(), "start_version": 100, "given_up": given_up,
        })).unwrap());
        let ending = LogEnding::Lost {
            evidence: LossEvidence {
                keepers: hot.members[..2].iter().map(|member| member.keeper).collect(), statement: Bytes::from_static(b"terminated"),
            },
            durable: RootedCheckpoint::rootless(end.clone()),
            successor: Some(Successor { pool: scope.pool.clone(), db: Uuid::from_u128(76) }),
        };
        let seal = || second.seal_terminal_at(head.version, ending.clone(), end.through, order.clone());

        let returns = async {
            tokio::time::sleep(Q / 2).await;
            keepers.restart(replaced[1].keeper);
        };
        let (refused, ()) = tokio::join!(seal(), returns);
        assert_eq!(refused.err(), Some(WriteFailure::Definite(Cause::Needed { through: end.through })));
        assert_eq!(second.head().await.unwrap(), head, "nothing was written");
        assert!(second.scoped_heads().unwrap().asking().entries.is_empty(), "no log stays bound after its seal");

        keepers.stop(replaced[1].keeper);
        seal().await.unwrap();
        assert_eq!(second.head().await.unwrap().value.unrooted_segment(), Some(end.genesis()));
    }
}
