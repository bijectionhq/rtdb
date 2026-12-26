#[path = "lost_end_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_end_step;
use lost_end_step as step;

use logkeeper_contract::{
    Checkpoint, CheckpointEvidence, Digest32, DurablePoint, EMPTY_CHAIN, EndCause, Head, Lsn, Member, RootBasis, SegmentGenesis, SegmentId, SegmentRef,
};
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod link;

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
    sealed_at_end: bool,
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
                    RootBasis::Lost { durable, .. } => evidence::survives_to(head.unrooted_segment().is_some(), durable.through().0),
                    _ => None,
                };
                let sealed_at_end = matches!(basis, RootBasis::Lost { durable, certificate } if seals(durable, certificate.segment));
                Ok(Self { db, successor: crate::log_address::successor(successor).1, end: end.0, last_masking: last_masking.0, durable, sealed_at_end })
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

    /// Whether a quorum fenced the lost segment itself at the end, so that no commit above the end was ever acknowledged.
    /// Otherwise one may have been: the end is the newest durable point, which can lie below the last acknowledged commit.
    pub fn sealed_at_end(self) -> bool { self.sealed_at_end }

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
        let fork = match birth {
            RootBasis::Fork { parent, cap } => Some((cap.0, crate::fork_child(parent, *cap).chain)),
            RootBasis::Empty | RootBasis::Checkpoint(_) | RootBasis::Lost { .. } => None,
        };
        step::birth(matches!(birth, RootBasis::Empty), EMPTY_CHAIN, fork)
            .map(|(position, chain)| Self { position, chain })
    }

    pub(crate) fn point(self) -> link::Point { link::Point { position: self.position, chain: self.chain } }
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
        if !step::same_id(next.db.as_bytes(), self.successor().as_bytes()) { return Err(broken_chain(next.db)); }
        self.append(next)
    }

    fn append(mut self, next: LostEnd) -> Result<Self> {
        let successor = next.successor.into_bytes();
        if !evidence::extends(next.durable, step::same_id(&successor, next.db.as_bytes()), step::named_before(&self.successors, &successor)) {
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

/// The segment before the lost one, when the loss gives it up as well: what is lost of it, and what each of its keepers
/// did when it was asked just before the End. The End's control record holds it. Only
/// [`crate::DatabaseLog::account_replaced`] makes one.
///
/// ```compile_fail
/// let given_up = rtdb_log::lost_end::GivenUp {
///     segment: String::new(), from: 1, through: 2, silent: vec![], absent: vec![],
/// };
/// ```
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GivenUp {
    /// Ids are in hexadecimal, because this lies in an untagged record and serde buffers no 128-bit number.
    segment: String,
    /// The first and last position whose acknowledged records are gone.
    from: u64,
    through: u64,
    /// Members that did not answer. Only the operator's statement says that their stores are gone.
    silent: Vec<GoneStore>,
    /// Members that signed that they store nothing of the segment.
    absent: Vec<GoneStore>,
}

/// One keeper and the exact store that the segment's genesis named.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoneStore {
    keeper: String,
    store: String,
}

fn hex_id(id: u128) -> String {
    let mut text = String::with_capacity(32);
    for byte in id.to_be_bytes() {
        let (high, low) = step::hex_byte(byte);
        text.push(char::from(high));
        text.push(char::from(low));
    }
    text
}

impl GoneStore {
    fn of(member: &Member) -> Self {
        Self { keeper: hex_id(member.keeper.0), store: hex_id(member.store.0) }
    }
}

impl GivenUp {
    /// `silent` are the members of the segment that ends at `end` which did not answer. Every other one signed its absence.
    pub(crate) fn of(end: &Checkpoint, from: Lsn, silent: &[Member]) -> Self {
        let header = end.genesis();
        Self {
            segment: hex_id(header.id().0),
            from: from.0,
            through: end.through.0,
            silent: silent.iter().map(GoneStore::of).collect(),
            absent: header.members.iter().filter(|member| step::absent(silent.contains(member))).map(GoneStore::of).collect(),
        }
    }

    /// Whether this accounts for every member of the segment that ends at `end`, from the position after `survivor`.
    pub(crate) fn accounts_for(&self, end: &Checkpoint, survivor: Survivor) -> bool {
        let header = end.genesis();
        step::given_up_range(
            step::same_end(self.segment == hex_id(header.id().0), self.through, end.through.0),
            evidence::complete(survivor.position, self.from, self.silent.len(), self.absent.len(), header.members.len()),
        ) && header.members.iter().map(GoneStore::of)
            .all(|store| step::accounted(self.silent.contains(&store), self.absent.contains(&store)))
    }
}

/// The selected predecessor and its genesis. The cell owns the remaining fields.
#[derive(serde::Deserialize)]
pub(crate) struct LossRecord {
    predecessor: u64,
    segment: LostSegment,
    survivor: Survivor,
    /// The version that the survivor's position has, as the birth root of the successor states it.
    start_version: Version,
    given_up: Option<GivenUp>,
}

impl crate::DatabaseLog {
    /// How far the versions of this database lie above its log positions, from the record of the loss that `head` ended it with.
    /// The loss kept both numbers of the place where its successor starts, and the distance never changes. A log without a
    /// scoped register belongs to no cell, so nothing was imported into it.
    pub async fn loss_line(&self, head: &logkeeper_contract::Versioned<Head>) -> Result<FrameCoordinates> {
        use logkeeper_contract::Refusal;

        let Some(registers) = self.scoped_heads() else { return Ok(FrameCoordinates::default()) };
        // This checks the record against the head.
        if self.lost_segment(head).await.map_err(crate::log_error)?.is_none() {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let record = registers.read_control_record(&self.db, &head.annex, crate::head_annex::ControlKind::Terminal).await
            .map_err(crate::log_error)?;
        let record: LossRecord = serde_json::from_slice(&record).map_err(|_| crate::log_error(Refusal::Corrupted))?;
        FrameCoordinates::aligned_at(Lsn(record.survivor.position), record.start_version)
    }
}

impl LossRecord {
    pub(crate) fn survivor(&self) -> Survivor { self.survivor }

    /// The lost segment, once the loss that a head records is certified. Kept evidence.
    pub(crate) fn checked_segment(
        &self, db: &logkeeper_contract::DbRef, version: logkeeper_contract::HeadVersion,
        end: logkeeper_contract::Lsn, basis: &RootBasis, verifier: &dyn logkeeper_contract::EvidenceVerifier,
    ) -> logkeeper_contract::ReadResult<SegmentRef> {
        use logkeeper_contract::{HeadVersion, Refusal};

        let RootBasis::Lost { certificate, durable } = basis else { return Err(Refusal::InvalidBasis); };
        let segment = self.segment.open().ok_or(Refusal::Corrupted)?;
        verifier.now().replication().refuse_other(segment.members())?;
        let unrooted = match durable {
            DurablePoint::Checkpoint(kept) if !kept.has_root() => Some(kept),
            _ => None,
        };
        let reach = evidence::Reach {
            durable: durable.through().0,
            end: end.0,
            covers_segment: durable.covers(segment.genesis.base),
            survivor: self.survivor.position,
            unrooted: unrooted.is_some(),
            accounted: unrooted.is_some_and(|kept| segment.genesis.replaced_end().as_ref() == Some(kept.as_ref())
                && self.given_up.as_ref().is_some_and(|given_up| given_up.accounts_for(kept, self.survivor))),
        };
        if !evidence::replaced_by(self.predecessor, version.0)
            || !segment.db().same_database(db)
            || !segment.genesis.well_formed_with_replication(verifier.now().replication())
            || !segment.genesis.verify_kept_writer_binding(verifier)
            || !evidence::holds(reach)
        {
            return Err(Refusal::InvalidBasis);
        }
        certificate.verify_kept(&segment, HeadVersion(self.predecessor), verifier)?;
        Ok(segment)
    }
}

fn seals(durable: &DurablePoint, lost: SegmentId) -> bool {
    let fenced = match durable {
        DurablePoint::Checkpoint(checkpoint) if matches!(checkpoint.evidence, CheckpointEvidence::Sealed { .. }) =>
            Some(checkpoint.genesis().id().0),
        _ => None,
    };
    evidence::nothing_above(fenced, lost.0)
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
            r#"{{"predecessor":4,"order":{{}},"segment":[1,2],"start_version":0,"survivor":{}}}"#,
            serde_json::to_string(&Survivor::of(&RootBasis::Empty).unwrap()).unwrap(),
        )).unwrap();
        assert_eq!(record.segment, LostSegment(vec![1, 2]));
        assert!(record.segment.open().is_none());
        assert!(serde_json::from_str::<LossRecord>(r#"{"predecessor":4,"order":{}}"#).is_err());
        let survivor = serde_json::to_string(&record.survivor).unwrap();
        let unversioned = format!(r#"{{"predecessor":4,"segment":[1,2],"survivor":{survivor}}}"#);
        assert!(serde_json::from_str::<LossRecord>(&unversioned).is_err(), "a record that tells no version is refused");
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
        let record = LossRecord { predecessor: 4, segment: LostSegment::of(&genesis), survivor, start_version: Version(0), given_up: None };
        let open = |record: &LossRecord, version, basis: &RootBasis| {
            record.checked_segment(&genesis.db, HeadVersion(version), Lsn(0), basis, &verifier)
        };
        assert_eq!(open(&record, 5, &basis).unwrap().id, segment.id);
        assert!(matches!(open(&record, 6, &basis), Err(Refusal::InvalidBasis)));
        let other = crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[2; 32]), Lsn(1));
        let swapped = LossRecord { predecessor: 4, segment: LostSegment::of(&other), survivor, start_version: Version(0), given_up: None };
        let above = LossRecord {
            predecessor: 4, segment: LostSegment::of(&genesis), survivor: Survivor { position: 1, ..survivor },
            start_version: Version(1), given_up: None,
        };
        assert!(matches!(open(&above, 5, &basis), Err(Refusal::InvalidBasis)), "no successor starts above the End");
        assert!(matches!(open(&swapped, 5, &basis), Err(Refusal::InvalidBasis)));
        let RootBasis::Lost { certificate, .. } = &mut basis else { unreachable!() };
        certificate.members.swap(0, 1);
        assert!(matches!(open(&record, 5, &basis), Err(Refusal::InvalidBasis)));
    }

    /// Only a fence of the lost segment itself says that nothing was acknowledged above the end. The fence of an older
    /// segment, a packet of the writer or no checkpoint says nothing about what a lost quorum acknowledged later.
    #[test]
    fn only_a_fence_of_the_lost_segment_shows_that_nothing_was_acknowledged_above_the_end() {
        use logkeeper_contract::{Checkpoint, FenceCertificate, LossCertificate, LossEvidence, Signer};
        let genesis = |seed: u8| crate::seal_pack::tests::test_genesis(&Signer::from_seed(&[seed; 32]), Lsn(1));
        let (lost, older) = (genesis(1), genesis(2));
        assert_ne!(lost.id(), older.id());
        let fenced = |of: &SegmentGenesis| DurablePoint::Checkpoint(Box::new(Checkpoint {
            db: of.db.clone(), through: Lsn(3), chain: [0; 32], root: [0; 32], last_masking: Lsn(0),
            evidence: CheckpointEvidence::Sealed { genesis: of.header(), fence_certificate: FenceCertificate { replies: vec![] }, tip: None },
        }));
        let successor = crate::log_address::successor_ref(logkeeper_testkit::test_pool("pool"), Uuid::from_u128(2));
        let sealed_at_end = |durable: DurablePoint| {
            let mut head = end(EndCause::Lost { successor: Some(successor.clone()) });
            let Head::End { basis, .. } = &mut head else { unreachable!() };
            *basis = RootBasis::Lost {
                durable,
                certificate: LossCertificate {
                    segment: lost.id(), round: 1, members: lost.members.clone(),
                    evidence: LossEvidence { keepers: Vec::new(), statement: Bytes::from_static(b"operator attestation") },
                    fences: FenceCertificate { replies: vec![] },
                },
            };
            LostEnd::checked(Uuid::from_u128(1), &head).unwrap().sealed_at_end()
        };
        assert!(sealed_at_end(fenced(&lost)));
        assert!(!sealed_at_end(fenced(&older)));
        assert!(!sealed_at_end(DurablePoint::Empty));
        assert!(!LostEnd::checked(Uuid::from_u128(1), &end(EndCause::Lost { successor: Some(successor.clone()) })).unwrap().sealed_at_end(),
            "a head without loss evidence shows nothing");
    }

    #[test]
    fn a_loss_chain_follows_each_loss_to_a_new_successor_only() {
        let id = Uuid::from_u128;
        let lost = |db, successor| LostEnd { db: id(db), successor: id(successor), end: 3, last_masking: 0, durable: Some(2), sealed_at_end: false };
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
