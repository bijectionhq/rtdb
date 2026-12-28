//! The segment evidence that an annex names by its digest.
//!
//! A segment genesis carries certificate chains, so no evidence that holds one has a bound that fits the annex. Such
//! evidence is always an object of its own, and a head or a record names it by digest.
//!
//! An object is stored before the write that names it, and nothing ever writes it again. A head that stops naming it does not
//! delete it: the same cut can be suspended again, which gives the same digest. The disposal of the database deletes every
//! object but the one that its last head names ([`delete_evidence`]). That head stays for good, and whoever reads it opens
//! the evidence of its End.

#[path = "kept_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept_evidence_step;

use rtdb_blob::{ObjectKey, RegisterSpace};
use rtdb_domain::placement::DbRef;
use rtdb_storage_encoding::format_tag;
use sha2::{Digest, Sha256};

use super::seal_preparations::{same_bytes, tagged_record};
use super::*;
use crate::head_annex::Control;
use kept_evidence_step::LastNames;

/// What a kept evidence proves. The tag of the kind opens the object and is under its digest, so evidence of one kind never
/// opens as another.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvidenceKind {
    /// What the End of a database was decided on. The body is `cell`'s `PreparedTerminal`, which `LossRecord` reads too.
    Terminal,
    /// The writer's seal of a suspended cut and the frame at it: `cell-records`' `KeptSeal`.
    FenceSeal,
}

impl EvidenceKind {
    /// A change to the body behind a tag takes the next version here.
    const fn tag(self) -> &'static [u8] {
        match self {
            Self::Terminal => format_tag::named(b"rtdb/evidence-terminal/v1\0"),
            Self::FenceSeal => format_tag::named(b"rtdb/evidence-fence-seal/v1\0"),
        }
    }

    /// The name that `body` has as evidence of this kind.
    pub fn digest(self, body: &[u8]) -> EvidenceDigest { digest_of(&tagged_record(self.tag(), body)) }
}

/// Names one object of the evidence of a database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EvidenceDigest(Digest32);

impl EvidenceDigest {
    pub fn bytes(&self) -> &Digest32 { &self.0 }

    /// The digest that [`Self::bytes`] gave, read from where it was stored.
    pub fn stored(bytes: Digest32) -> Self { Self(bytes) }
}

fn digest_of(object: &[u8]) -> EvidenceDigest { EvidenceDigest(Sha256::digest(object).into()) }

fn evidence_key(db: &DbRef, digest: EvidenceDigest) -> String {
    sidecar_key(db, &format!("evidence/{}", rtdb_storage_encoding::ordered_hex::hex_bytes(&digest.0)))
}

impl ScopedHeadRegisters {
    /// Stores `body` before a write that names it. The same evidence again is a success.
    pub async fn keep_evidence(&self, db: &DbRef, kind: EvidenceKind, body: Bytes) -> WriteResult<EvidenceDigest> {
        let object = Bytes::from(tagged_record(kind.tag(), &body));
        let digest = digest_of(&object);
        match create_idempotent(self.store.as_ref(), &evidence_key(db, digest), object).await {
            Ok(None) => Ok(digest),
            // Other bytes are under a name that is the digest of these.
            Ok(Some(_)) => Err(Cause::Corrupted.into()),
            Err(RegisterError::Ambiguous) => Err(WriteFailure::unknown(UnknownCause::Register)),
            Err(error) => Err(read_error(error).into()),
        }
    }

    /// The evidence that a head or a record of `db` names. An object that is gone is
    /// [`Ruling::EvidenceMissing`], and one with other bytes is damage. Neither ever says that no evidence was needed.
    pub async fn evidence(&self, db: &DbRef, kind: EvidenceKind, digest: EvidenceDigest) -> Result<Bytes, HeadRefusal> {
        let key = evidence_key(db, digest);
        let read = self.store.get(&key).await.map_err(read_error)?;
        let (object, _) = read.ok_or(Ruling::EvidenceMissing(key))?;
        if !same_bytes(&digest_of(&object).0, &digest.0) { return Err(Cause::Corrupted.into()); }
        Ok(object.slice_ref(format_tag::body(kind.tag(), &object).ok_or(Cause::Corrupted)?))
    }

    /// The evidence that the End of `db` selected, from the annex of its head.
    pub async fn terminal_evidence(&self, db: &DbRef, annex: &[u8]) -> Result<Bytes, HeadRefusal> {
        let annex = HeadAnnex::decode(annex).ok_or(Cause::Corrupted)?;
        let Some(digest) = terminal_of(annex.control) else { return Err(Cause::InvalidBasis.into()) };
        self.evidence(db, EvidenceKind::Terminal, digest).await
    }
}

/// The digest that a Terminal control names. No other control names the evidence of an End.
fn terminal_of(control: Option<Control>) -> Option<EvidenceDigest> {
    if let Some(Control::Terminal { digest }) = control { Some(digest) } else { None }
}

/// The last value of the head of a database whose registers are disposed of.
#[derive(Clone, Copy, Debug)]
pub enum LastHead<'a> {
    /// The database ended, and this head stays.
    Ended(&'a Versioned<Head>),
    /// The id was retired before any birth, and names no evidence.
    Unborn,
}

impl LastHead<'_> {
    /// The evidence that the head names. An End without a Terminal control names none.
    fn names(self) -> ReadResult<Option<EvidenceDigest>> {
        let Self::Ended(head) = self else { return Ok(None) };
        let named = HeadAnnex::decode(&head.annex).map(|annex| terminal_of(annex.control));
        match kept_evidence_step::last_names(matches!(head.value, Head::Ended { .. }), named) {
            LastNames::NotEnded => Err(Cause::InvalidBasis),
            LastNames::Unreadable => Err(Cause::Corrupted),
            LastNames::Names(digest) => Ok(digest),
        }
    }
}

/// Deletes the kept evidence of `db`, also that of ends and suspensions that never took effect, except the object that its
/// `last` head names. It can stop anywhere, and calling it again goes on. The other records beside the head stay: the prepared
/// seals, the held votes and the manifest of a restore. The disposal may not read or delete them.
///
/// `registers` is RTDB's own register space, never Logkeeper's bucket of heads. The caller is the disposal of the registers
/// of `db`. It has proved the end of `db` from `last`, and everything that reads the other evidence is done: the collection of
/// its history, and every receipt that names a suspended cut.
pub async fn delete_evidence(registers: &RegisterSpace, db: &DbRef, last: LastHead<'_>) -> rtdb_value::error::Result<()> {
    let stored = |key: String| -> rtdb_value::error::Result<ObjectKey> {
        ObjectKey::new(key).map_err(Anomaly::from)?
            .strip_prefix(registers.prefix()).ok_or_else(|| crate::log_error(Cause::NotInScope))
    };
    let named = last.names().map_err(crate::log_error)?.map(|digest| stored(evidence_key(db, digest))).transpose()?;
    let directory = stored(sidecar_key(db, "evidence"))?;
    let kept = registers.list_all(Some(&directory), &rtdb_blob::ReadContext::foreground()).await?;
    for object in kept.into_iter().filter(|object| kept_evidence_step::is_disposed(named.as_ref().map(|key| *key == object.key))) {
        if registers.delete_tagged(&object.key, &object.tag).await? == rtdb_blob::DeleteOutcome::Conflict {
            return Err(crate::log_error(Cause::Busy));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_domain::placement::{PoolId, Scope};

    use super::*;

    fn db(domain: &str, pool: &str) -> DbRef {
        let pool = PoolId::new(domain.to_owned().try_into().unwrap(), pool.to_owned().try_into().unwrap());
        Scope { cell: "cell".to_owned().try_into().unwrap(), pool }.db(Uuid::from_u128(1))
    }

    fn is_missing(read: Result<Bytes, HeadRefusal>) -> bool {
        matches!(read, Err(HeadRefusal::Ruled(Ruling::EvidenceMissing(_))))
    }

    #[tokio::test]
    async fn kept_evidence_follows_its_database_through_a_move_and_a_repeat_is_a_success() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper_testkit::MemoryRegisters::new()));
        let body = Bytes::from_static(b"order");
        let digest = registers.keep_evidence(&db("d1", "p1"), EvidenceKind::Terminal, body.clone()).await.unwrap();
        assert_eq!(registers.keep_evidence(&db("d1", "p1"), EvidenceKind::Terminal, body.clone()).await, Ok(digest));
        assert_eq!(EvidenceKind::Terminal.digest(&body), digest);
        assert_eq!(registers.evidence(&db("d1", "p2"), EvidenceKind::Terminal, digest).await, Ok(body));
        assert!(is_missing(registers.evidence(&db("d12", "p1"), EvidenceKind::Terminal, digest).await));
    }

    fn annex_of(control: Control) -> Bytes { HeadAnnex { control: Some(control), ..HeadAnnex::default() }.encode().unwrap() }

    fn last_head(db: &DbRef, annex: Bytes) -> Versioned<Head> {
        let cause = EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo: Bytes::new() };
        Versioned { value: Head::Ended { cut: SealedCut::empty([0; 32]), cause }, version: HeadVersion(4), annex, owner: crate::log_address::group_id(&db.pool) }
    }

    #[tokio::test]
    async fn a_disposal_keeps_the_evidence_that_the_last_head_names_and_no_other_and_can_run_again() {
        let store = rtdb_store::register::RegisterStore::in_memory();
        let registers = store.space();
        let ended = db("d1", "p1");
        let context = rtdb_blob::ReadContext::foreground();
        let at = |digest| ObjectKey::new(evidence_key(&ended, digest)).unwrap().strip_prefix(registers.prefix()).unwrap();
        let (end, fence, refused) =
            (EvidenceKind::Terminal.digest(b"end"), EvidenceKind::FenceSeal.digest(b"fence"), EvidenceKind::Terminal.digest(b"refused"));
        for digest in [end, fence, refused] { registers.create(&at(digest), Bytes::from_static(b"kept")).await.unwrap(); }
        let beside = |db: &DbRef, name| ObjectKey::new(sidecar_key(db, name)).unwrap().strip_prefix(registers.prefix()).unwrap();
        let records = [crate::scoped_head::staging::MANIFEST, "seal-preparations", "held-votes"].map(|name| beside(&ended, name));
        for key in &records { registers.create(key, Bytes::from_static(b"kept")).await.unwrap(); }

        let sealed = Head::Sealed { cut: SealedCut::empty([0; 32]), proof: DurablePoint::Empty };
        let live = Versioned { value: sealed, ..last_head(&ended, Bytes::new()) };
        let damaged = last_head(&ended, Bytes::from_static(b"other"));
        for unproven in [&live, &damaged] {
            delete_evidence(registers, &ended, LastHead::Ended(unproven)).await.unwrap_err();
            for kept in [end, fence, refused] { assert!(registers.get_tagged(&at(kept), &context).await.unwrap().is_some()); }
            for kept in &records { assert!(registers.get_tagged(kept, &context).await.unwrap().is_some()); }
        }

        let head = last_head(&ended, annex_of(Control::Terminal { digest: end }));
        for _ in 0..2 {
            delete_evidence(registers, &ended, LastHead::Ended(&head)).await.unwrap();
            assert!(registers.get_tagged(&at(end), &context).await.unwrap().is_some());
            for gone in [fence, refused] { assert!(registers.get_tagged(&at(gone), &context).await.unwrap().is_none()); }
            for other in &records { assert!(registers.get_tagged(other, &context).await.unwrap().is_some(), "no evidence, and not Control's"); }
        }
        delete_evidence(registers, &ended, LastHead::Ended(&last_head(&ended, Bytes::new()))).await.unwrap();
        assert!(registers.get_tagged(&at(end), &context).await.unwrap().is_none(), "this End names no evidence");
    }

    #[tokio::test]
    async fn the_disposal_of_an_unborn_id_deletes_its_evidence_alone_and_can_run_again() {
        let store = rtdb_store::register::RegisterStore::in_memory();
        let registers = store.space();
        let (ended, sibling) = (db("d1", "p1"), DbRef { db: Uuid::from_u128(2), ..db("d1", "p1") });
        let stored = |db: &DbRef, name: &str| ObjectKey::new(sidecar_key(db, name)).unwrap().strip_prefix(registers.prefix()).unwrap();
        let context = rtdb_blob::ReadContext::foreground();
        let (first, second) = (stored(&ended, "evidence/00"), stored(&ended, "evidence/01"));
        let others = [stored(&ended, "seal-preparations"), stored(&sibling, "evidence/00")];
        for key in [&first, &second].into_iter().chain(&others) {
            registers.create(key, Bytes::from_static(b"kept")).await.unwrap();
        }
        for _ in 0..2 {
            delete_evidence(registers, &ended, LastHead::Unborn).await.unwrap();
            for gone in [&first, &second] { assert!(registers.get_tagged(gone, &context).await.unwrap().is_none()); }
        }
        for other in &others { assert!(registers.get_tagged(other, &context).await.unwrap().is_some()); }
    }

    #[tokio::test]
    async fn missing_damaged_and_foreign_evidence_is_refused_and_never_told_as_none() {
        let store = Arc::new(logkeeper_testkit::MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = db("d1", "p1");
        let digest = registers.keep_evidence(&db, EvidenceKind::Terminal, Bytes::from_static(b"order")).await.unwrap();
        assert_ne!(EvidenceKind::FenceSeal.digest(b"order"), digest, "the kind is under the digest");
        assert_eq!(registers.evidence(&db, EvidenceKind::FenceSeal, digest).await, Err(Cause::Corrupted.into()));

        let ended = annex_of(Control::Terminal { digest });
        assert_eq!(registers.terminal_evidence(&db, &ended).await, Ok(Bytes::from_static(b"order")));
        assert!(is_missing(registers.terminal_evidence(&db, &annex_of(Control::Terminal { digest: EvidenceDigest([0; 32]) })).await));
        let resume = annex_of(Control::Resume(Bytes::from_static(b"order")));
        assert_eq!(registers.terminal_evidence(&db, &resume).await, Err(Cause::InvalidBasis.into()));

        let key = evidence_key(&db, digest);
        let (_, tag) = store.get(&key).await.unwrap().unwrap();
        store.put_if(&key, Bytes::from_static(b"other bytes"), Condition::Matches(tag)).await.unwrap();
        assert_eq!(registers.terminal_evidence(&db, &ended).await, Err(Cause::Corrupted.into()));
        let again = registers.keep_evidence(&db, EvidenceKind::Terminal, Bytes::from_static(b"order")).await;
        assert_eq!(again, Err(Cause::Corrupted.into()));
    }
}
