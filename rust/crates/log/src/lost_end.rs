#[path = "lost_end_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_end_step;
use lost_end_step as step;
#[path = "lost_end_w39_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lost_end_w39_step;

use logkeeper_contract::{
    Checkpoint, CheckpointEvidence, Digest32, DurablePoint, EMPTY_CHAIN, EndCause, EvidenceVerifier, Head, HeadVersion, LossCertificate, Lsn,
    Member, ReadResult, Refusal, SegmentGenesis, SegmentId, SegmentRef, Versioned,
};
use rtdb_domain::placement::DbRef;
use rtdb_frame_evidence::{ended::EndedIssuer, frame_header::FrameCoordinates};
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::{RootBasis, ended::{HeadEnd, ReadEnd}, log_address::database_id};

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
    issuer: EndedIssuer,
    successor: Uuid,
    end: u64,
    last_masking: u64,
    durable: Option<u64>,
    sealed_at_end: bool,
}

impl From<LostEnd> for EndedIssuer {
    fn from(lost: LostEnd) -> Self { lost.issuer }
}

impl LostEnd {
    /// Whether a checked head declares a loss, including a loss with no successor.
    pub fn is_lost(head: &Head) -> bool {
        matches!(head, Head::Ended { cause: EndCause::Lost { .. }, .. })
    }

    /// The witness of `db`'s declared loss, from `head`, `db`'s head as read from its log. Refuses [`crate::errors::MULTI_NOT_LOST`] for any
    /// other head, and for a loss that names no successor: nothing then reads the lost database's files in its place. A head
    /// whose cause and annex disagree is refused as damaged.
    pub fn checked(db: Uuid, head: &Versioned<Head>) -> Result<Self> {
        let read = ReadEnd::of(head).map_err(crate::log_error)?;
        let (Some(ReadEnd { end: HeadEnd::Lost { successor: Some(successor) }, cut, last_masking }),
            Head::Ended { cause: EndCause::Lost { durable, certificate }, .. }) = (read, &head.value)
        else {
            return Err(Anomaly::from_code(crate::errors::MULTI_NOT_LOST, format!("{db} has not ended in a declared loss naming a successor, so its roots stay")));
        };
        Ok(Self {
            issuer: EndedIssuer::from_head(db, &head.value).ok_or_else(|| crate::log_error(Refusal::Corrupted))?,
            successor: successor.db, end: cut.through.0, last_masking: last_masking.0,
            durable: evidence::survives_to(head.value.unrooted_segment().is_some(), durable.through().0),
            sealed_at_end: seals(durable, certificate.segment),
        })
    }

    pub fn db(self) -> Uuid { self.issuer.database() }

    pub fn successor(self) -> Uuid { self.successor }

    pub fn end(self) -> u64 { self.end }

    /// The last masking record that the End knew of.
    pub fn last_masking(self) -> u64 { self.last_masking }

    /// The last position of this database's own log that survived the loss: that of the newest durable checkpoint, or zero for
    /// a database lost before one, whatever it was born on. `None` for an End without a root until [`crate::DatabaseLog::surviving`] read where its successor starts.
    pub fn durable(self) -> Option<u64> { self.durable }

    /// Whether a quorum fenced the lost segment itself at the end, so that no commit above the end was ever acknowledged.
    /// Otherwise one may have been: the end is the newest durable point, which can lie below the last acknowledged commit.
    pub fn sealed_at_end(self) -> bool { self.sealed_at_end }

    /// This loss with the position its successor starts at, which only the End's control record names.
    pub(crate) fn surviving_at(self, survivor: Option<Survivor>) -> Self {
        Self { durable: survivor.map(|survivor| survivor.position_in(self.db())), ..self }
    }
}

/// Where the successor of a declared loss starts: the end of its birth basis and the history's chain digest there. The
/// End's control record holds it, since an End without a root names a position above it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Survivor {
    /// The database whose log `position` is in, and none for an empty history. It is not the lost one where that was lost
    /// before its first root of its own: its successor is then born on the root that it was born on itself.
    history: Option<Uuid>,
    position: u64,
    chain: Digest32,
}

impl Survivor {
    /// `None` for a basis no loss successor is born on.
    pub fn of(birth: &RootBasis) -> Option<Self> {
        let parent = birth.parent();
        step::birth(matches!(birth, RootBasis::Empty), EMPTY_CHAIN, parent.map(|parent| (parent.through.0, parent.chain)))
            .map(|(position, chain)| Self { history: parent.map(|parent| database_id(parent.log_ref.log)), position, chain })
    }

    /// The last position of the log of `db` that this keeps. A history of another database is all before the first one.
    fn position_in(self, db: Uuid) -> u64 { lost_end_w39_step::kept_position(self.history == Some(db), self.position) }

    /// Whether this is no root of a database other than `db`.
    fn is_of(self, db: Uuid) -> bool { lost_end_w39_step::is_of_lost(self.history.map(|history| history == db)) }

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
        if !step::same_id(next.db().as_bytes(), self.successor().as_bytes()) { return Err(broken_chain(next.db())); }
        self.append(next)
    }

    fn append(mut self, next: LostEnd) -> Result<Self> {
        let successor = next.successor.into_bytes();
        if !evidence::extends(next.durable, step::same_id(&successor, next.db().as_bytes()), step::named_before(&self.successors, &successor)) {
            return Err(broken_chain(next.db()));
        }
        self.successors.push(successor);
        self.last = next;
        Ok(self)
    }

    /// The database that continues the lost history now.
    pub fn successor(&self) -> Uuid { self.last.successor }

    /// The database whose declared loss the current successor was born from.
    pub fn last_lost(&self) -> Uuid { self.last.db() }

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
            evidence::complete(survivor.position_in(database_id(end.log_ref.log)), self.from, self.silent.len(), self.absent.len(), header.members.len()),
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
    pub async fn loss_line(&self, head: &Versioned<Head>) -> Result<FrameCoordinates> {
        let Some(registers) = self.scoped_heads() else { return Ok(FrameCoordinates::default()) };
        // This checks the record against the head.
        if self.lost_segment(head).await.map_err(crate::log_error)?.is_none() {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let record = registers.terminal_evidence(&self.db, &head.annex).await.map_err(crate::log_error)?;
        let record: LossRecord = serde_json::from_slice(&record).map_err(|_| crate::log_error(Refusal::Corrupted))?;
        FrameCoordinates::aligned_at(Lsn(record.survivor.position_in(self.database())), record.start_version)
    }
}

impl LossRecord {
    pub(crate) fn survivor(&self) -> Survivor { self.survivor }

    /// The lost segment, once the loss that a head records is certified. Kept evidence. `end` is the position of the ended cut,
    /// and `durable` and `certificate` are of its [`EndCause::Lost`].
    pub(crate) fn checked_segment(
        &self, db: &DbRef, version: HeadVersion, end: Lsn, durable: &DurablePoint, certificate: &LossCertificate,
        verifier: &dyn EvidenceVerifier,
    ) -> ReadResult<SegmentRef> {
        let segment = self.segment.open().ok_or(Refusal::Corrupted)?;
        verifier.now().replication().refuse_other(segment.members())?;
        let unrooted = unrooted(durable);
        let reach = evidence::Reach {
            durable: durable.through().0,
            end: end.0,
            covers_segment: durable.covers(segment.genesis.base),
            survivor: self.survivor.position_in(db.db),
            unrooted: unrooted.is_some(),
            accounted: unrooted.is_some_and(|kept| segment.genesis.replaced_end().as_ref() == Some(kept.as_ref())
                && self.given_up.as_ref().is_some_and(|given_up| given_up.accounts_for(kept, self.survivor))),
        };
        if !self.tells_of(&segment, db, version, durable, verifier)
            || !segment.genesis.verify_kept_writer_binding(verifier)
            || !evidence::holds(reach)
        {
            return Err(Refusal::InvalidBasis);
        }
        certificate.verify_kept(&segment, HeadVersion(self.predecessor), verifier)?;
        Ok(segment)
    }

    /// Whether this record stands right before `version`, on a well-formed segment of `db`, with a place where its successor may start.
    fn tells_of(
        &self, segment: &SegmentRef, db: &DbRef, version: HeadVersion, durable: &DurablePoint, verifier: &dyn EvidenceVerifier,
    ) -> bool {
        evidence::replaced_by(self.predecessor, version.0)
            && crate::log_address::names(segment.log_ref(), db)
            && lost_end_w39_step::may_start(self.survivor.is_of(db.db), durable.checkpoint().is_some_and(Checkpoint::has_root))
            && segment.genesis.well_formed_with_replication(verifier.now().replication())
    }
}

/// The newest durable checkpoint, where it names no root.
#[allow(clippy::borrowed_box, reason = "The caller compares it with `Box::as_ref`.")]
fn unrooted(durable: &DurablePoint) -> Option<&Box<Checkpoint>> {
    match durable {
        DurablePoint::Checkpoint(kept) if !kept.has_root() => Some(kept),
        _ => None,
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
    use logkeeper_contract::{FenceCertificate, NO_ROOT, Signer};

    use crate::{ended::fixtures::{closed, cut, head, lost, lost_at, sealed, split}, seal_pack::tests::test_genesis, terminal_memo::TerminalMemo};

    use super::*;

    fn genesis(seed: u8) -> SegmentGenesis { test_genesis(&Signer::from_seed(&[seed; 32]), Lsn(1)) }

    /// A checkpoint at `through` that the fence of `of` proves.
    fn fenced(of: &SegmentGenesis, through: u64, opaque_root_digest: Digest32) -> Checkpoint {
        Checkpoint {
            log_ref: of.log_ref.clone(), through: Lsn(through), chain: [3; 32], opaque_root_digest,
            evidence: CheckpointEvidence::Sealed { genesis: of.header(), fence_certificate: FenceCertificate { replies: Vec::new() }, tip: None },
        }
    }

    fn born_on(parent: Checkpoint) -> Survivor { Survivor::of(&RootBasis::Fork { parent: Box::new(parent) }).unwrap() }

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

    /// The loss of a database that wrote nothing below the lost segment.
    fn loss_of(genesis: &SegmentGenesis) -> (DurablePoint, LossCertificate) {
        let Head::Ended { cause: EndCause::Lost { durable, certificate }, .. } = lost_at(DurablePoint::Empty, genesis, Some(2)).value else {
            unreachable!()
        };
        (durable, certificate)
    }

    fn record(genesis: &SegmentGenesis, survivor: Survivor) -> LossRecord {
        LossRecord { predecessor: 4, segment: LostSegment::of(genesis), survivor, start_version: Version(0), given_up: None }
    }

    #[test]
    fn loss_reopens_only_the_certified_hot_installation() {
        let genesis = genesis(1);
        let segment = SegmentRef::new(genesis.clone());
        let verifier = logkeeper_testkit::TestIdentities::new();
        let db = crate::log_address::database(&genesis.log_ref).unwrap();
        let (durable, mut certificate) = loss_of(&genesis);
        let survivor = Survivor::of(&RootBasis::Empty).unwrap();
        let open = |record: &LossRecord, version, certificate: &LossCertificate| {
            record.checked_segment(&db, HeadVersion(version), Lsn(0), &durable, certificate, &verifier)
        };
        let kept = record(&genesis, survivor);
        assert_eq!(open(&kept, 5, &certificate).unwrap().id, segment.id);
        assert!(matches!(open(&kept, 6, &certificate), Err(Refusal::InvalidBasis)));
        let above = record(&genesis, born_on(fenced(&genesis, 1, [1; 32])));
        assert!(matches!(open(&above, 5, &certificate), Err(Refusal::InvalidBasis)), "no successor starts above the End");
        assert!(matches!(open(&record(&self::genesis(2), survivor), 5, &certificate), Err(Refusal::InvalidBasis)));
        let other = DbRef { db: Uuid::from_u128(8), ..db.clone() };
        assert!(matches!(kept.checked_segment(&other, HeadVersion(5), Lsn(0), &durable, &certificate, &verifier), Err(Refusal::InvalidBasis)));
        certificate.members.swap(0, 1);
        assert!(matches!(open(&kept, 5, &certificate), Err(Refusal::InvalidBasis)));
    }

    /// A fork that is lost before its first root of its own hands its successor the root that it was born on. That root lies in the
    /// log of an older database, whose positions say nothing about the lost log.
    #[test]
    fn a_fork_lost_before_a_root_of_its_own_continues_from_the_root_it_was_born_on() {
        let genesis = genesis(1);
        let verifier = logkeeper_testkit::TestIdentities::new();
        let db = crate::log_address::database(&genesis.log_ref).unwrap();
        let (durable, certificate) = loss_of(&genesis);
        let mut parent = fenced(&genesis, 9, [1; 32]);
        parent.log_ref.log = crate::log_address::log_id(Uuid::from_u128(8));
        let inherited = born_on(parent);
        assert_eq!((inherited.position_in(db.db), inherited.position_in(Uuid::from_u128(8))), (0, 9));
        let kept = record(&genesis, inherited);
        assert!(kept.checked_segment(&db, HeadVersion(5), Lsn(0), &durable, &certificate, &verifier).is_ok());
        let rooted = DurablePoint::Checkpoint(Box::new(fenced(&genesis, 3, [1; 32])));
        assert!(matches!(kept.checked_segment(&db, HeadVersion(5), Lsn(3), &rooted, &certificate, &verifier), Err(Refusal::InvalidBasis)),
            "a root of its own survives");
    }

    /// Only a fence of the lost segment itself says that nothing was acknowledged above the end. The fence of an older
    /// segment, a packet of the writer or no checkpoint says nothing about what a lost quorum acknowledged later.
    #[test]
    fn only_a_fence_of_the_lost_segment_shows_that_nothing_was_acknowledged_above_the_end() {
        let (gone, older) = (genesis(1), genesis(2));
        assert_ne!(gone.id(), older.id());
        let end = |durable: DurablePoint| LostEnd::checked(Uuid::from_u128(7), &lost_at(durable, &gone, Some(2))).unwrap();
        let at = |of: &SegmentGenesis| DurablePoint::Checkpoint(Box::new(fenced(of, 3, [1; 32])));
        let wrong_database = lost_at(at(&gone), &gone, Some(2));
        assert!(LostEnd::checked(Uuid::from_u128(1), &wrong_database).is_err());
        assert!(end(at(&gone)).sealed_at_end());
        assert!(!end(at(&older)).sealed_at_end());
        assert!(!end(DurablePoint::Empty).sealed_at_end());
    }

    #[test]
    fn only_a_point_with_a_root_shows_where_the_history_ends() {
        let end = |durable: DurablePoint| LostEnd::checked(Uuid::from_u128(7), &lost_at(durable, &genesis(1), Some(2))).unwrap();
        let at = |root| DurablePoint::Checkpoint(Box::new(fenced(&genesis(2), 3, root)));
        assert_eq!(end(DurablePoint::Empty).durable(), Some(0));
        assert_eq!((end(at([1; 32])).end(), end(at([1; 32])).durable()), (3, Some(3)));
        let bare = end(at(NO_ROOT));
        assert_eq!((bare.end(), bare.durable()), (3, None));
        assert_eq!(bare.surviving_at(Survivor::of(&RootBasis::Empty)).durable(), Some(0));
    }

    #[test]
    fn a_loss_chain_follows_each_loss_to_a_new_successor_only() {
        let id = Uuid::from_u128;
        let lost = |db, successor| LostEnd::checked(id(db), &crate::ended::fixtures::lost(Some(successor))).unwrap();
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
        let named = lost(Some(2));
        let lost_end = LostEnd::checked(db, &named).unwrap();
        assert_eq!((lost_end.db(), lost_end.successor(), lost_end.last_masking()), (db, successor, 2));
        let decided = TerminalMemo { successor, capture_digest: [7; 32] }.encode();
        for head in [sealed(cut(3), DurablePoint::Empty), lost(None), closed(b""), closed(decided.bytes()), split(&[2, 3])] {
            assert_eq!(LostEnd::checked(db, &head).unwrap_err().code, crate::errors::MULTI_NOT_LOST, "{head:?}");
        }
        assert!(LostEnd::checked(db, &head(named.value, bytes::Bytes::new())).is_err(), "a loss that lost its annex names nobody");
    }
}
