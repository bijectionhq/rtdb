//! RTDB's head register, as Logkeeper sees it: a plain compare-and-set over the bytes of one head.
//!
//! Logkeeper only gets and puts. The object behind a head key holds more than Logkeeper's record: the writer epoch, the
//! recorded cut, the evidence of the birth and of the restores, or the mark of a private restore. A get shows the record
//! alone, and a put keeps or renews the rest. So this register is no plain object store, and nobody reaches the head bytes
//! past it.
//!
//! Whatever RTDB has against a write is said before Logkeeper is called ([`super::judge`]). A put checks it again on the very
//! object that it replaces, because the head can move in between. Its refusal then reaches Logkeeper as an answer of a store
//! that wrote nothing, and carries no reason: the next judgement names it.

use logkeeper::segment_inventory_key;
use logkeeper::SegmentInventory;

use super::*;
use crate::refusal::HeadRefusal;

#[path = "register_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_w50_step;
use register_w50_step::Replacement;

/// Why a head was not written. The register's own answers stay as they are, because an ambiguous one is settled by a read.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Unwritten {
    Register(RegisterError),
    Refused(HeadRefusal),
}

impl From<RegisterError> for Unwritten {
    fn from(error: RegisterError) -> Self { Self::Register(error) }
}

impl From<HeadRefusal> for Unwritten {
    fn from(refusal: HeadRefusal) -> Self { Self::Refused(refusal) }
}

impl From<Cause> for Unwritten {
    fn from(cause: Cause) -> Self { Self::Refused(cause.into()) }
}

impl From<Ruling> for Unwritten {
    fn from(ruling: Ruling) -> Self { Self::Refused(ruling.into()) }
}

impl Unwritten {
    pub(super) fn lost(&self) -> bool { *self == Self::Register(RegisterError::Lost) }

    pub(super) fn refusal(self) -> HeadRefusal {
        match self {
            Self::Refused(refusal) => refusal,
            Self::Register(error) => match error {
                RegisterError::Busy | RegisterError::Lost => Cause::Busy,
                RegisterError::Denied { operation, object } => Cause::StorageDenied { access: logkeeper_proto::StorageAccess::of(operation.changes()), object },
                RegisterError::Unprovisioned { .. } => Cause::Corrupted,
                RegisterError::Ambiguous | RegisterError::Failed(_) => Cause::Unreachable,
            }.into(),
        }
    }

    /// What Logkeeper is told. Nothing was written, and no answer here says that a head or a record is damaged or gone.
    pub(super) fn register(self) -> RegisterError {
        match self {
            Self::Register(error) => error,
            Self::Refused(refusal) => match Cause::from(refusal) {
                Cause::Busy | Cause::NotWriter => RegisterError::Busy,
                Cause::StorageDenied { access, object } => RegisterError::denied(crate::refusal::request_for(access), object),
                other => RegisterError::Failed(format!("RTDB refused the head: {other:?}")),
            },
        }
    }
}

pub(crate) fn read_error(error: impl Into<Unwritten>) -> Cause { error.into().refusal().into() }

/// Logkeeper keeps the inventory of a log's segments and the words about destroyed stores beside the heads. RTDB has nothing
/// to say about either.
fn beside_the_heads(key: &str) -> bool { key.starts_with(HEAD_ANNEX_ROOT) }

impl ScopedHeadRegisters {
    /// Logkeeper's own record of the segments of `log`, whatever pool wrote them. It has each one from before its key was made
    /// until its key and all its stores are settled.
    pub(crate) async fn segments_on_record(&self, log: &LogRef) -> ReadResult<SegmentInventory> {
        match self.store.get(&segment_inventory_key(log)).await.map_err(read_error)? {
            None => Ok(SegmentInventory::default()),
            Some((bytes, _)) => SegmentInventory::decode(log, &bytes).ok_or(Cause::Corrupted),
        }
    }
}

/// A stored head as the register decoded it: the record, the epoch of its writer, the cut and the version of its last seal.
pub(super) type Before = (HeadRecord, u64, RecordedCut, HeadVersion);

/// One seal of a head, and what of it only its sender knows.
pub(super) struct Transition<'a> {
    pub(super) current: &'a Before,
    /// The evidence that goes with the head that is replaced.
    pub(super) evidence: BirthEvidence<'a>,
    pub(super) next: &'a HeadRecord,
    /// Logkeeper's bytes of `next`.
    pub(super) record: &'a [u8],
    pub(super) epoch: u64,
    /// The seal goes on in the tenure of the head that it replaces.
    pub(super) rolls: bool,
    /// It takes the head to another pool under the Move that the head selects.
    pub(super) moves: bool,
    /// The ticket of the private restore that stages it.
    pub(super) ticket: Option<&'a [u8]>,
}

impl bijection_object_store::Objects for ScopedHeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if beside_the_heads(key) { return self.store.get(key).await; }
            let Some(read) = self.load_head(key).await? else { return Ok(None) };
            // The tombstone of a retired reservation is a head that ended before its first record.
            if let Some(receipt) = UnbornFenceReceipt::decode(&read.head) {
                let head = retired(key, &receipt).ok_or_else(malformed)?;
                return Ok(Some((head.bytes().into(), read.tag)));
            }
            // A private restore is invisible here: the head is the parked one that it hides.
            let (public, _) = restore::select(&read.head, true).ok_or_else(malformed)?;
            let (_, _, _, record, _) = decode(public).ok_or_else(malformed)?;
            Ok(Some((Bytes::copy_from_slice(record), read.tag)))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            if beside_the_heads(key) { return self.store.put_if(key, bytes, condition).await; }
            self.put_head(key, bytes, condition).await.map_err(Unwritten::register)
        })
    }
}

/// The head that the tombstone at `key` stands for, if it is of the database that the key names.
pub(super) fn retired(key: &str, receipt: &UnbornFenceReceipt) -> Option<HeadRecord> {
    let log = log_ref(&receipt.child);
    (key == head_key(&log)).then(|| crate::unborn::retired_head(&log))
}

/// The open head that a roll finds, and the one that it writes.
fn rolled(before: &HeadRecord, next: &HeadRecord) -> Option<ownership::Rolled> {
    let (Head::Open { segment, writer, genesis }, Head::Open { writer: following, genesis: opened, .. }) = (&before.head, &next.head)
        else { return None };
    Some(ownership::Rolled {
        same_database: before.log_ref == next.log_ref,
        same_writer: writer == following,
        same_node: genesis.writer_node == opened.writer_node,
        left: segment.0,
        follows: match &opened.predecessor {
            Predecessor::Segment { id, .. } => Some(id.0),
            _ => None,
        },
    })
}

/// The batch at which an End closed the last segment, where a quorum held it.
fn held_batch(head: &Head) -> Option<&BatchSeal> {
    match head {
        Head::Ended { cause: EndCause::Closed { held, .. }, .. } => held.as_deref(),
        _ => None,
    }
}

impl ScopedHeadRegisters {
    async fn put_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, Unwritten> {
        let next = HeadRecord::decode(&bytes).ok_or_else(malformed)?;
        if key != head_key(&next.log_ref) { return Err(malformed().into()); }
        let Condition::Matches(expected) = condition else { return self.put_birth(key, &next, &bytes).await };
        let object = self.matching_head(key, &expected).await?;
        // Logkeeper saw the public head, also where a restore hides it.
        let (public, _) = restore::select(object.bytes(), true).ok_or_else(malformed)?;
        let (head, epoch, cut, _, last_seal) = decode(public).ok_or_else(malformed)?;
        if !head.log_ref.same_log(&next.log_ref) { return Err(malformed().into()); }
        let current = (head, epoch, cut, last_seal);
        // A seal draws a nonce, and an annex write keeps the one that stands. So the bytes alone tell them apart.
        match current.0.prepare_nonce(next.nonce) {
            None => self.put_annex(&object, &current, &next, &bytes).await,
            Some(_) => self.put_seal(key, &object, &current, &next, &bytes).await,
        }
    }

    async fn put_birth(&self, key: &str, next: &HeadRecord, record: &Bytes) -> Result<Tag, Unwritten> {
        if !annex_step::birth(next.version.0, matches!(&next.head, Head::Sealed { .. }), next.annex.len()) {
            return Err(malformed().into());
        }
        Self::check_birth_annex(next)?;
        let source = self.cut_source(&next.log_ref);
        if let CutSource::Own { gone } = source { Self::admit_own(gone, next, None, false)?; }
        let cut = self.cut(source, next, None).await.map_err(cut_refusal)?;
        Self::carried_annex(None, &next.annex)?;
        let birth = BirthEvidence::default().after_seal(&next.head, next.version.0);
        let stored = encode_with_birth(next.version.0, cut, record, birth, next.version)?;
        Ok(self.commit_head(Replaced::nothing(key), stored).await?.into_tag())
    }

    async fn put_annex(
        &self, object: &HeadObject, current: &Before, next: &HeadRecord, record: &Bytes,
    ) -> Result<Tag, Unwritten> {
        let (head, epoch, cut, last_seal) = current;
        if !annex_step::accepts(
            (head.version.0, head.nonce), (next.version.0, next.nonce), matches!(&head.head, Head::Ended { .. }),
            head.log_ref == next.log_ref, head.head == next.head,
        ) {
            return Err(malformed().into());
        }
        if restore::marked(object.bytes()) { return Err(RegisterError::Busy.into()); }
        if matches!(self.cut_source(&next.log_ref), CutSource::Own { .. }) { return Err(malformed().into()); }
        Self::admit_annex(&head.annex, &next.annex)?;
        let (evidence, ..) = split_birth(object.bytes()).ok_or_else(malformed)?;
        let stored = encode_with_birth(*epoch, *cut, record, evidence, *last_seal)?;
        Ok(self.commit_head(Replaced::unsealed(object), stored).await?.into_tag())
    }

    /// Whether a write that seals nothing may put `annex` in the place of `current`.
    pub(super) fn admit_annex(current: &Bytes, annex: &Bytes) -> Result<(), Unwritten> {
        let old = Self::require_unfenced_annex(current)?;
        let proposed = HeadAnnex::decode(annex).ok_or_else(malformed)?;
        if !control::admitted(proposed.control.as_ref().map(Control::kind), false, false, false)
            || !annex_step::direct(Self::history(&old), Self::history(&proposed))
        {
            return Err(malformed().into());
        }
        Ok(())
    }

    /// Only an End judged on the exact marked object may take a hidden restore with it.
    fn check_replacement(
        object: &HeadObject, head: &HeadRecord, next: &HeadRecord, said: &judge::Said, ending: bool,
    ) -> Result<(), Unwritten> {
        let hidden = restore::marked(object.bytes());
        let named = said.ends_over.as_ref().filter(|_| ending).map(|mark| restore::ends(object.bytes(), mark));
        match register_w50_step::replacement(hidden, named) {
            Replacement::Lost => return Err(RegisterError::Lost.into()),
            Replacement::Busy => return Err(RegisterError::Busy.into()),
            Replacement::Proceed => {}
        }
        if !annex_step::successor(head.version.0, next.version.0, matches!(&head.head, Head::Ended { .. })) {
            return Err(RegisterError::Lost.into());
        }
        Ok(())
    }

    async fn put_seal(
        &self, key: &str, object: &HeadObject, current: &Before, next: &HeadRecord, record: &Bytes,
    ) -> Result<Tag, Unwritten> {
        let (head, held, ..) = current;
        let said = self.judged(key, head.version);
        let ending = matches!(&next.head, Head::Ended { .. });
        Self::check_replacement(object, head, next, &said, ending)?;
        let source = self.cut_source(&next.log_ref);
        let own = matches!(source, CutSource::Own { .. });
        if let CutSource::Own { gone } = source { Self::admit_own(gone, next, Some(current), said.recovers)?; }
        let moves = head.log_ref.owner != next.log_ref.owner;
        if moves { self.adopt(head, next)?; }
        let rolls = said.roll.map(|segment| ownership::goes_on(segment.0, rolled(head, next)));
        let epoch = ownership::sealed_epoch(rolls, *held, next.version.0).ok_or(RegisterError::Lost)?;
        // No drop order ends a node's own log, so its End selects no control.
        if ending && !own { self.admit_end(head, next).await?; }
        let (public, _) = restore::select(object.bytes(), true).ok_or_else(malformed)?;
        let (evidence, ..) = split_birth(public).ok_or_else(malformed)?;
        let transition = Transition {
            current, evidence, next, record, epoch, rolls: rolls.is_some(), moves, ticket: None,
        };
        self.commit_seal(key, object, source, transition, ending, said).await
    }

    async fn commit_seal(
        &self, key: &str, object: &HeadObject, source: CutSource<'_>, transition: Transition<'_>, ending: bool, said: judge::Said,
    ) -> Result<Tag, Unwritten> {
        let (head, ..) = transition.current;
        let next = transition.next;
        let moves = transition.moves;
        let sealed = match self.sealed(source, transition).await {
            Ok((stored, wakes)) => self.release(object, moves || wakes, ending, said.recovers).map(|replaced| (stored, replaced)),
            Err(refused) => Err(refused),
        };
        let (stored, replaced) = match sealed {
            Ok(sealed) => sealed,
            Err(refused) => {
                // A seal that won since the first comparison retires what this one prepared. Then this one lost.
                self.matching_head(key, object.tag()).await?;
                return Err(refused);
            }
        };
        self.ask_last(key, head, next).await?;
        let tag = self.commit_head(replaced, stored).await?.into_tag();
        self.retire_seal_preparations(&next.log_ref, head.version).await;
        Ok(tag)
    }

    /// A node's own log is born empty and only rolls open, until another node ends it. Its slot cannot import a parked cut, a
    /// private restore or an annex from another placement.
    fn admit_own(gone: bool, next: &HeadRecord, before: Option<&Before>, recovers: bool) -> Result<(), Unwritten> {
        let bare = next.annex.is_empty() && !recovers;
        let held = before.map(|(head, _, cut, _)| head.log_ref == next.log_ref && *cut == RecordedCut::default());
        let opens = match &next.head {
            Head::Sealed { proof: DurablePoint::Empty, .. } => Opens::Empty,
            Head::Open { .. } => Opens::Segment,
            Head::Ended { cause: EndCause::Closed { memo, held: None, .. }, .. } if memo.is_empty() => Opens::End,
            _ => Opens::Other,
        };
        if own_log::admits(gone, bare, held, opens) { Ok(()) } else { Err(malformed().into()) }
    }

    /// The parked head of another pool becomes one of this pool under the Move that it selects. It changes in nothing else.
    fn adopt(&self, head: &HeadRecord, next: &HeadRecord) -> Result<(), Unwritten> {
        let destination = self.source.get()
            .is_some_and(|bound| bound.served.owner == next.log_ref.owner && bound.served.cluster == next.log_ref.cluster);
        let adopting = ownership::MoveSeal {
            names_destination: true,
            keeps_annex: head.annex == next.annex,
            consumes: selected_move(&head.annex)?.is_some(),
            leaves_source: true,
        };
        let unchanged = ownership::Unchanged {
            annex: head.annex == next.annex,
            image: matches!((&head.head, &next.head), (Head::Sealed { .. }, Head::Sealed { .. }) if head.head == next.head),
        };
        match ownership::adopts(adopting, destination, unchanged) {
            ownership::Adoption::Adopted => Ok(()),
            ownership::Adoption::Lost => Err(Cause::NotFenced.into()),
            ownership::Adoption::Malformed => Err(malformed().into()),
        }
    }

    /// The End of a database goes over the head that its order names, and records the held batch that the order selects.
    async fn admit_end(&self, head: &HeadRecord, next: &HeadRecord) -> Result<(), Unwritten> {
        if !ownership::may_end(
            false, head.log_ref == next.log_ref, matches!(&next.head, Head::Ended { cause: EndCause::Lost { .. }, .. }),
            matches!(&head.head, Head::Open { .. }),
        ) {
            return Err(RegisterError::Lost.into());
        }
        let held = held_batch(&next.head);
        if let Some(held) = held {
            let (Head::Open { genesis, .. }, Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. }) = (&head.head, &next.head)
                else { return Err(RegisterError::Lost.into()) };
            if !register_w50_step::held_end(genesis == last.as_ref(), next.head.matches_held_terminal(&head.log_ref, held)) {
                return Err(RegisterError::Lost.into());
            }
        }
        self.check_order(&next.log_ref, head.version, matches!(&head.head, Head::Ended { .. }), &next.annex, held).await
    }

    /// Whether the terminal evidence that `annex` selects is the order for an End over the head at `version`.
    pub(super) async fn check_order(
        &self, log: &LogRef, version: HeadVersion, ended: bool, annex: &Bytes, held: Option<&BatchSeal>,
    ) -> Result<(), Unwritten> {
        #[derive(serde::Deserialize)]
        struct TerminalPredecessor {
            predecessor: u64,
            held: Option<Vec<u8>>,
        }
        let annex = HeadAnnex::decode(annex).ok_or_else(malformed)?;
        // An End without an order is a mistake of its sender, and asking again does not help.
        let Some(Control::Terminal { digest }) = annex.control else { return Err(Cause::Malformed.into()) };
        let db = log_address::database(log).map_err(|_| malformed())?;
        let evidence = self.evidence(&db, EvidenceKind::Terminal, digest).await?;
        let selected: TerminalPredecessor = serde_json::from_slice(&evidence).map_err(|_| malformed())?;
        // Two controls can name the same predecessor and held batch while they select different incidents or drop orders.
        if selected.predecessor != version.0 { return Err(RegisterError::Lost.into()); }
        let same = match (&selected.held, held) {
            (Some(bytes), Some(batch)) => BatchSeal::decode(bytes).as_ref() == Some(batch),
            _ => false,
        };
        let stated = crate::end_order::stated_order(&evidence).map_err(|_| malformed())?;
        if !ownership::selects_held(selected.held.is_some(), held.is_some(), same)
            || !ownership::install_order(ended, stated.map(|order| *order.bytes()), annex.end_order.map(|order| *order.bytes()))
        {
            return Err(RegisterError::Lost.into());
        }
        Ok(())
    }

    /// The stored bytes of the head that a seal installs, and whether the seal is the wake that a Resume prepared. A public
    /// seal and a staged one take their cut, evidence and annex by the same rules.
    pub(super) async fn sealed(&self, source: CutSource<'_>, seal: Transition<'_>) -> Result<(Bytes, bool), Unwritten> {
        let Transition { current: before, evidence, next, record, epoch, rolls, moves, ticket } = seal;
        let (current, ..) = before;
        let own = matches!(source, CutSource::Own { .. });
        let supplied;
        let (cut, birth) = if let (Head::Open { .. }, Head::Sealed { cut: parked, .. }) = (&current.head, &next.head) {
            let (cut, attached) = self.open_park_cut(&next.log_ref, current.version, parked, &next.annex, ticket).await?;
            if attached.is_empty() {
                (cut, evidence)
            } else {
                // A private birth and its parked cut have one comparison. Verify the exact genesis again against this head.
                let prior = (!evidence.birth.is_empty()).then_some(evidence.birth == attached.as_slice());
                if !register_w50_step::attached_birth(ticket.is_some(), prior) { return Err(malformed().into()); }
                self.check_attachment(current, next, parked, cut, &attached)?;
                supplied = attached;
                (cut, BirthEvidence { birth: &supplied, ..evidence })
            }
        } else {
            (self.cut(source, next, Some(before)).await.map_err(cut_refusal)?, evidence)
        };
        let wakes = self.seal_control(current, next, ticket, own, moves).await?;
        let birth = if rolls { birth } else { birth.after_seal(&next.head, epoch) };
        Ok((encode_with_birth(epoch, cut, record, birth, next.version)?, wakes))
    }

    fn check_attachment(
        &self, current: &HeadRecord, next: &HeadRecord, parked: &SealedCut, cut: RecordedCut, attached: &[u8],
    ) -> Result<(), Unwritten> {
        let proof = decode_birth(&current.log_ref, attached, self.replication)?.ok_or_else(malformed)?;
        seal_preparations::check_park_birth(
            &current.head, masked_through(&current.annex)?, parked, masked_through(&next.annex)?, cut, &proof,
        )?;
        Ok(())
    }

    async fn seal_control(
        &self, current: &HeadRecord, next: &HeadRecord, ticket: Option<&[u8]>, own: bool, moves: bool,
    ) -> Result<bool, Unwritten> {
        let carried = Self::carried_annex(Some(&current.annex), &next.annex)?;
        let wakes = match carried.selected_control(ControlKind::Resume) {
            None => false,
            Some(control) => {
                if ticket.is_some() { return Err(Ruling::Resuming.into()); }
                self.check_wake(current, next, control).await?;
                true
            }
        };
        if !own && !control::admitted(
            carried.control.as_ref().map(Control::kind), moves, matches!(&next.head, Head::Ended { .. }), wakes,
        ) {
            return Err(malformed().into());
        }
        Ok(wakes)
    }

    /// `next` is the wake that the Resume on `current` prepared, and no other seal.
    async fn check_wake(&self, current: &HeadRecord, next: &HeadRecord, resume: &Control) -> Result<(), Unwritten> {
        let (Head::Sealed { .. }, Head::Open { genesis, .. }) = (&current.head, &next.head)
            else { return Err(Ruling::Resuming.into()) };
        let wake = Next::Open { checkpoint: None, last_allowed: None };
        let Planned::Install { base, last_allowed, predecessor } =
            successor(&Versioned::from(current.clone()), wake.clone(), Recovered::NotRun)?
            else { return Err(malformed().into()) };
        let plain = crate::segment_continuity::matches_cold_install(genesis, base, last_allowed, &predecessor);
        let same_annex = current.annex == next.annex;
        if !ownership::wakes(current.log_ref == next.log_ref, same_annex, plain, same_annex) {
            return Err(Ruling::Resuming.into());
        }
        // The preparation is addressed by the envelope, which this head and its annex give again.
        let envelope = SealEnvelope::new(&current.log_ref, current.version, wake).with_annex(current.annex.clone());
        self.require_prepared_resume(&envelope, resume).await
    }
}

/// The Move that an annex selects.
pub(super) fn selected_move(annex: &Bytes) -> Result<Option<Control>, Unwritten> {
    Ok(HeadAnnex::decode(annex).ok_or_else(malformed)?.selected_control(ControlKind::Move).cloned())
}

/// Why the cut of a fenced segment could not be recorded. The seal can be tried again, and nothing is told of the records.
pub(super) fn cut_refusal(error: Anomaly) -> Unwritten {
    if let Some(denied) = crate::register_denial(&error, bijection_object_store::ObjectOperation::Get) { return denied.into(); }
    if error.code == crate::errors::REFUSED_BUSY { return RegisterError::Busy.into(); }
    tracing::warn!(code = %error.code.name, "The cut of a fenced segment could not be recorded in its head");
    RegisterError::Failed(error.message.unwrap_or_default().to_string()).into()
}
