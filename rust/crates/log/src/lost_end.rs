use logkeeper_contract::{Digest32, DurablePoint, EMPTY_CHAIN, EndCause, Head, RootBasis, SegmentGenesis, SegmentRef};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Passive: `db`'s log ended in a declared loss whose `End` names `successor`, as a checked head read it. Only
/// [`LostEnd::checked`] builds one, so no caller can release a database's roots on its own belief that it was lost.
///
/// ```compile_fail
/// let lost = crate::lost_end::LostEnd { db: uuid::Uuid::nil(), successor: uuid::Uuid::nil(), end: 0, last_masking: 0 };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LostEnd {
    db: Uuid,
    successor: Uuid,
    end: u64,
    last_masking: u64,
    durable: Option<u64>,
}

impl LostEnd {
    /// Whether a checked head declares a loss, including a loss with no successor.
    pub fn is_lost(head: &Head) -> bool {
        matches!(head, Head::End { cause: EndCause::Lost { .. }, .. })
    }

    /// The witness of `db`'s declared loss, from `head`, `db`'s head as read from its log. Refuses [`crate::errors::MULTI_NOT_LOST`] for any
    /// other head, and for a loss that names no successor: nothing then reads the lost database's files in its place.
    pub fn checked(db: Uuid, head: &Head) -> Result<Self> {
        match head {
            Head::End { end, basis, cause: EndCause::Lost { successor: Some(successor) }, last_masking, .. } => {
                // The durable point comes only from the checked head's loss evidence; any other basis names none.
                let durable = match basis {
                    // The recorded end of a segment that was lost as well. No image reaches it, so nothing survives there.
                    RootBasis::Lost { .. } if head.unrooted_segment().is_some() => None,
                    RootBasis::Lost { durable, .. } => Some(durable_position(durable)),
                    _ => None,
                };
                Ok(Self { db, successor: crate::log_address::successor(successor).1, end: end.0, last_masking: last_masking.0, durable })
            }
            _ => Err(Anomaly::from_code(crate::errors::MULTI_NOT_LOST, format!("{db} has not ended in a declared loss naming a successor, so its roots stay"))),
        }
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn successor(self) -> Uuid { self.successor }

    pub fn end(self) -> u64 { self.end }

    /// The last masking record that the End knew of.
    pub fn last_masking(self) -> u64 { self.last_masking }

    /// The position that survived the loss, as its checked `RootBasis::Lost` names it: the newest durable checkpoint,
    /// a fork child's inherited cap, or zero for a database lost empty. `None` when the head carries no loss evidence,
    /// and for an End without a root until [`crate::DatabaseLog::surviving`] read where its successor starts.
    pub fn durable(self) -> Option<u64> { self.durable }

    /// This loss with the position its successor starts at, which only the End's control record names.
    pub(crate) fn surviving_at(self, survivor: Option<Survivor>) -> Self {
        Self { durable: survivor.map(|survivor| survivor.position), ..self }
    }
}

/// Where the successor of a declared loss starts: the end of its birth basis and the history's chain digest there. The
/// End's control record holds it, since an End without a root names a position above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Survivor {
    position: u64,
    chain: Digest32,
}

impl Survivor {
    /// `None` for a basis no loss successor is born on.
    pub fn of(birth: &RootBasis) -> Option<Self> {
        match birth {
            RootBasis::Empty => Some(Self { position: 0, chain: EMPTY_CHAIN }),
            RootBasis::Fork { parent, cap } => Some(Self { position: cap.0, chain: crate::fork_child(parent, *cap).chain }),
            RootBasis::Checkpoint(_) | RootBasis::Lost { .. } => None,
        }
    }
}

/// The declared losses that lead from one lost database to the database that continues its history now. Only
/// [`crate::PoolLog::loss_chain`] builds one, from the checked head of every database on the way.
///
/// ```compile_fail
/// let chain = rtdb_log::lost_end::LossChain { last: todo!(), successors: vec![] };
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LossChain {
    last: LostEnd,
    /// Every successor, oldest first. The last one is `last`'s.
    successors: Vec<[u8; 16]>,
}

impl LossChain {
    pub(crate) fn begin(first: LostEnd) -> Result<Self> {
        Self { last: first, successors: Vec::new() }.append(first)
    }

    /// The chain after `next`, the declared loss of this chain's successor.
    pub(crate) fn followed_by(self, next: LostEnd) -> Result<Self> {
        if next.db != self.successor() { return Err(broken_chain(next.db)); }
        self.append(next)
    }

    fn append(mut self, next: LostEnd) -> Result<Self> {
        let successor = next.successor.into_bytes();
        // A loss without its evidence names no surviving history, and a database never succeeds itself.
        if next.durable.is_none() || next.successor == next.db || self.successors.contains(&successor) {
            return Err(broken_chain(next.db));
        }
        self.successors.push(successor);
        self.last = next;
        Ok(self)
    }

    /// The database that continues the lost history now.
    pub fn successor(&self) -> Uuid { self.last.successor }

    /// The database whose declared loss the current successor was born from.
    pub fn last_lost(&self) -> Uuid { self.last.db }

    pub fn successors(&self) -> &[[u8; 16]] { &self.successors }
}

fn broken_chain(db: Uuid) -> Anomaly {
    Anomaly::from_code(crate::errors::MULTI_NOT_LOST, format!("the declared loss of {db} does not name the history that survived it"))
}

/// The hot segment a declared loss gave up, committed in the End's control record. The `Lost` head names only the
/// durable point, so without this no reader could find the segment to destroy its key.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct LostSegment(Vec<u8>);

impl LostSegment {
    pub fn of(genesis: &SegmentGenesis) -> Self { Self(genesis.bytes()) }

    pub fn open(&self) -> Option<SegmentRef> { SegmentGenesis::decode(&self.0).map(SegmentRef::new) }
}

/// The selected predecessor and its genesis. The cell owns the remaining fields.
#[derive(serde::Deserialize)]
pub(crate) struct LossRecord {
    predecessor: u64,
    segment: LostSegment,
    survivor: Survivor,
}

impl LossRecord {
    pub(crate) fn survivor(&self) -> Survivor { self.survivor }

    pub(crate) fn checked_segment(
        &self, db: &logkeeper_contract::DbRef, version: logkeeper_contract::HeadVersion,
        end: logkeeper_contract::Lsn, basis: &RootBasis, verifier: &dyn logkeeper_contract::IdentityVerifier,
    ) -> logkeeper_contract::ReadResult<SegmentRef> {
        use logkeeper_contract::{HeadVersion, Refusal};

        let RootBasis::Lost { certificate, durable } = basis else { return Err(Refusal::InvalidBasis); };
        let segment = self.segment.open().ok_or(Refusal::Corrupted)?;
        if self.predecessor.checked_add(1) != Some(version.0)
            || !segment.db().same_database(db)
            || !segment.genesis.well_formed_with_replication(verifier.replication())
            || !segment.genesis.verify_writer_binding(verifier)
            || durable.through() != end
            || !durable.covers(segment.genesis.base)
            || self.survivor.position > end.0
            || matches!(durable, DurablePoint::Checkpoint(kept)
                if !kept.has_root() && segment.genesis.replaced_end().as_ref() != Some(kept.as_ref()))
        {
            return Err(Refusal::InvalidBasis);
        }
        certificate.verify(&segment, HeadVersion(self.predecessor), verifier)?;
        Ok(segment)
    }
}

fn durable_position(durable: &DurablePoint) -> u64 {
    match durable {
        DurablePoint::Empty => 0,
        DurablePoint::Fork { cap, .. } => cap.0,
        DurablePoint::Checkpoint(checkpoint) => checkpoint.through.0,
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{Lsn, RootBasis};
    use crate::terminal_memo::TerminalMemo;

    use super::*;

    fn end(cause: EndCause) -> Head {
        Head::End { end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) }
    }

    fn terminal(memo: Bytes) -> EndCause {
        EndCause::Terminal { last: None, held: None, memo }
    }

    fn decided_head() -> Head {
        let memo = TerminalMemo { successor: Uuid::from_u128(9), capture_digest: [7; 32] };
        end(terminal(memo.encode().bytes().clone()))
    }

    /// P5-10-lost-log-destruction: a control record that names no segment, or an unreadable one, names nothing to destroy.
    #[test]
    fn a_loss_record_yields_only_the_segment_it_carries() {
        let record: LossRecord = serde_json::from_str(&format!(
            r#"{{"predecessor":4,"order":{{}},"segment":[1,2],"survivor":{}}}"#,
            serde_json::to_string(&Survivor::of(&RootBasis::Empty).unwrap()).unwrap(),
        )).unwrap();
        assert_eq!(record.segment, LostSegment(vec![1, 2]));
        assert!(record.segment.open().is_none());
        assert!(serde_json::from_str::<LossRecord>(r#"{"predecessor":4,"order":{}}"#).is_err());
    }

    #[test]
    fn loss_reopens_only_the_certified_hot_installation() {
        use logkeeper_contract::{FenceCertificate, HeadVersion, LossCertificate, LossEvidence, Refusal, Signer};
        let genesis = crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[1; 32]), Lsn(1));
        let segment = SegmentRef::new(genesis.clone());
        let verifier = logkeeper_testkit::TestIdentities::new();
        let mut basis = RootBasis::Lost {
            durable: DurablePoint::Empty,
            certificate: LossCertificate {
                segment: segment.id, round: 4, members: genesis.members.clone(),
                evidence: LossEvidence {
                    keepers: genesis.members.iter().map(|m| m.keeper).collect(),
                    statement: Bytes::from_static(b"operator attestation"),
                },
                fences: FenceCertificate { replies: vec![] },
            },
        };
        let survivor = Survivor::of(&RootBasis::Empty).unwrap();
        let record = LossRecord { predecessor: 4, segment: LostSegment::of(&genesis), survivor };
        let open = |record: &LossRecord, version, basis: &RootBasis| {
            record.checked_segment(&genesis.db, HeadVersion(version), Lsn(0), basis, &verifier)
        };
        assert_eq!(open(&record, 5, &basis).unwrap().id, segment.id);
        assert!(matches!(open(&record, 6, &basis), Err(Refusal::InvalidBasis)));
        let other = crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[2; 32]), Lsn(1));
        let swapped = LossRecord { predecessor: 4, segment: LostSegment::of(&other), survivor };
        let above = LossRecord { predecessor: 4, segment: LostSegment::of(&genesis), survivor: Survivor { position: 1, ..survivor } };
        assert!(matches!(open(&above, 5, &basis), Err(Refusal::InvalidBasis)), "no successor starts above the End");
        assert!(matches!(open(&swapped, 5, &basis), Err(Refusal::InvalidBasis)));
        let RootBasis::Lost { certificate, .. } = &mut basis else { unreachable!() };
        certificate.members.swap(0, 1);
        assert!(matches!(open(&record, 5, &basis), Err(Refusal::InvalidBasis)));
    }

    #[test]
    fn a_loss_chain_follows_each_loss_to_a_new_successor_only() {
        let id = Uuid::from_u128;
        let lost = |db, successor| LostEnd { db: id(db), successor: id(successor), end: 3, last_masking: 0, durable: Some(2) };
        let chain = LossChain::begin(lost(1, 2)).unwrap().followed_by(lost(2, 3)).unwrap();
        assert_eq!((chain.last_lost(), chain.successor()), (id(2), id(3)));
        assert_eq!(chain.successors(), [id(2).into_bytes(), id(3).into_bytes()]);
        assert!(chain.clone().followed_by(lost(2, 4)).is_err(), "another database's loss does not extend it");
        assert!(chain.followed_by(lost(3, 2)).is_err(), "a successor appears once");
        assert!(LossChain::begin(LostEnd { durable: None, ..lost(1, 2) }).is_err(), "a loss without evidence names no surviving history");
    }

    #[test]
    fn only_a_declared_loss_naming_a_successor_witnesses_a_release() {
        let db = Uuid::from_u128(1);
        let successor = Uuid::from_u128(2);
        let named = crate::log_address::successor_ref(logkeeper_testkit::test_pool("pool"), successor);
        let lost = LostEnd::checked(db, &end(EndCause::Lost { successor: Some(named.clone()) })).unwrap();
        assert_eq!((lost.db(), lost.successor()), (db, successor));
        let cold = Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) }, root: Bytes::new(), basis: RootBasis::Empty });
        for head in [cold, end(EndCause::Lost { successor: None }), end(terminal(Bytes::new())), decided_head()] {
            assert_eq!(LostEnd::checked(db, &head).unwrap_err().code, crate::errors::MULTI_NOT_LOST, "{head:?}");
        }
    }

}
