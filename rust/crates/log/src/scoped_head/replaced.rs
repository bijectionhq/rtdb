//! One head object, and what one write of head bytes replaces.
//!
//! A [`HeadObject`] is a key, the bytes at it and the tag that names those bytes, all from one read or from one write that
//! succeeded. `commit_head` takes a [`Replaced`] and conditions its write on exactly the object inside. Only this file forms
//! either, so no write can join the bytes it judged to the tag or the key of another object, and a seal cannot reach a head
//! whose mark was read from another object, or was never read.

#[path = "replaced_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced_step;

use bytes::Bytes;
use replaced_step::Over;
use logkeeper::{Condition, RegisterError, Tag};
use logkeeper_contract::{Head, SealEnvelope};
use logkeeper_proto::put_if_exact;

use super::installed_keepers::KeepersOnRecord;
use super::ownership::Leave;
use super::{
    HeadRecord, HeadView, RestoreTurn, ScopedHeadRegisters, annex_step, decode, malformed, open_segments, ownership,
    quarantine_register_refusal, restore, revision, revision_exhausted, visible,
};
use crate::head_annex::{control, HeadAnnex};

/// Only [`ScopedHeadRegisters::head_object`], [`ScopedHeadRegisters::published`] and
/// [`ScopedHeadRegisters::commit_head`] form one.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct HeadObject {
    key: String,
    stored: Bytes,
    tag: Tag,
    /// The generation of the birth gate that `tag` names, while `stored` is the initial head inside it. A write finishes
    /// that birth before it replaces the head.
    gate: Option<u64>,
}

impl HeadObject {
    pub(super) fn key(&self) -> &str { &self.key }

    pub(super) fn bytes(&self) -> &Bytes { &self.stored }

    pub(super) fn tag(&self) -> &Tag { &self.tag }

    pub(super) fn into_tag(self) -> Tag { self.tag }

    /// Whether the birth of this head is still unfinished, so its annex slots may be missing.
    pub(super) fn is_gated(&self) -> bool { self.gate.is_some() }
}

pub(super) struct Replaced<'a>(Over<&'a str, &'a HeadObject>);

impl<'a> Replaced<'a> {
    /// For a create-only write at `key`, which replaces no head.
    pub(super) fn nothing(key: &'a str) -> Self { Self(replaced_step::nothing(key)) }

    /// For a write that seals nothing: an annex or control edit, birth evidence, and a private restore's staging,
    /// exposure or cancellation. `commit_head` refuses it if it changes the public tenure, and compares the segments it
    /// leaves open. A restore starts only over a head without a mark.
    pub(super) fn unsealed(object: &'a HeadObject) -> Self { Self(replaced_step::unsealed(object)) }

    fn object(&self) -> Option<&'a HeadObject> {
        replaced_step::object(self.0)
    }

    fn key(&self) -> &'a str {
        match self.0 {
            Over::Nothing(key) => key,
            Over::Unjudged(object) | Over::Judged(object) => &object.key,
        }
    }
}

/// Whether `next` keeps the tenure that `before` shows the public, or publishes the private restore inside it.
fn leaves_tenure(before: &[u8], next: &[u8]) -> Result<bool, RegisterError> {
    fn public(bytes: &[u8]) -> Result<(HeadRecord, (u64, u64), bool), RegisterError> {
        let (selected, private) = replaced_step::public_view(restore::select(bytes, true)).ok_or_else(malformed)?;
        let (head, epoch, last_seal) = replaced_step::header(decode(selected)).ok_or_else(malformed)?;
        Ok((head, replaced_step::tenure(epoch, last_seal.0), private))
    }
    let (held, at, was_private) = public(before)?;
    let (head, then, private) = public(next)?;
    let same = replaced_step::same_head(held.db == head.db, held.head == head.head);
    Ok(ownership::unsealed(at, then, same, was_private, private))
}

impl ScopedHeadRegisters {
    /// The tagged head object at `key`. It writes nothing: under a birth gate it is the initial head with the gate's tag.
    pub(super) async fn head_object(&self, key: &str) -> Result<Option<HeadObject>, RegisterError> {
        let read = replaced_step::bind(key, self.load_head(key).await?.map(|read| ((read.head, read.gate), read.tag)));
        Ok(read.map(|(key, (stored, gate), tag)| HeadObject { key: key.to_owned(), stored, tag, gate }))
    }

    /// The same head once its birth is finished, so its annex slots stand. `Lost` when another head replaced it.
    pub(super) async fn published(&self, object: HeadObject) -> Result<HeadObject, RegisterError> {
        let Some(generation) = object.gate else { return Ok(object) };
        let tag = self.publish_read_birth(&object.key, generation, &object.stored, &object.tag).await?;
        Ok(HeadObject { tag, gate: None, ..object })
    }

    /// The revision comes from the complete object named by the condition.
    /// The selected restore view can have a much older version and header.
    ///
    /// Every write over a head goes through here. None opens a segment whose keepers `on_record` does not name, a seal
    /// brings a `replaced` that was judged on this object, and no other write changes the public tenure. The answer is the
    /// object that the write installed.
    pub(super) async fn commit_head(
        &self, replaced: Replaced<'_>, bytes: Bytes, on_record: &KeepersOnRecord,
    ) -> Result<HeadObject, RegisterError> {
        let key = replaced.key();
        let held = replaced.object();
        let before = held.map(|object| open_segments(&object.stored)).transpose()?.unwrap_or_default();
        if !annex_step::installs(open_segments(&bytes)?, before, on_record.segment(key)) {
            return Err(malformed());
        }
        if let Over::Unjudged(object) = replaced.0 && !leaves_tenure(&object.stored, &bytes)? {
            return Err(malformed());
        }
        let mut next = bytes::BytesMut::from(bytes);
        revision::stamp(held.map(|object| object.stored.as_ref()), &mut next).map_err(|error| match error {
            revision::Failure::Short => malformed(),
            revision::Failure::Exhausted => revision_exhausted(),
        })?;
        let condition = match held {
            None => Condition::Absent,
            Some(object) => Condition::Matches(self.published(object.clone()).await?.tag),
        };
        let stored = next.freeze();
        let tag = match condition {
            Condition::Absent => self.publish_birth_head(key, stored.clone()).await?,
            condition => put_if_exact(self.store.as_ref(), key, stored.clone(), condition).await?,
        };
        Ok(HeadObject { key: key.to_owned(), stored, tag, gate: None })
    }

    /// Leave for `envelope` to install `next` over the head in `object`. The judged head is decoded here, from the bytes
    /// that the write names, so every wake, roll, takeover, park and private restore is compared, whoever sends it.
    ///
    /// `controlled` says that the seal consumes the Move or the Resume that this head selects. A head has one control
    /// slot, and an incident recorded against a Move or a Resume takes that slot for the marked Standing, so a head that
    /// still selects one carries no mark.
    pub(super) async fn release<'a>(
        &self, object: &'a HeadObject, envelope: &SealEnvelope, next: &HeadRecord, controlled: bool,
    ) -> Result<Replaced<'a>, RegisterError> {
        let raw = object.stored.as_ref();
        let turn = RestoreTurn::from_seal(envelope)?;
        let (current, ..) = visible(raw, HeadView::Current(turn.as_ref()))?;
        if current.version != envelope.expected() { return Err(RegisterError::Lost); }
        // A private restore seals over its own working head, and the mark is on the public one.
        let judged = match restore::decode(raw) {
            Some(pending) => pending.base(&current.db).ok_or_else(malformed)?.0,
            None => current,
        };
        let selected = HeadAnnex::decode(&judged.annex).ok_or_else(malformed)?.control_digest;
        let fence = control::write_fence(selected.map(|entry| (entry.kind, entry)));
        let selects = control::selects_transfer(fence);
        let ending = matches!(&next.head, Head::End { .. });
        let recovers = envelope.recovery().is_some();
        // A resolution passes whatever the mark says, so it spends no read on it.
        let asks = match ownership::leave(controlled, selects, ending, recovers) {
            Leave::Refused => return Err(malformed()),
            Leave::Consumes => return Ok(Replaced(Over::Judged(object))),
            Leave::Resolves => false,
            Leave::Asks => true,
        };
        let annex = self.require_unfenced_write(&judged).await?;
        let marked = asks && self.marked(&judged.db, annex).await?;
        if ownership::held_back(marked, ending, recovers) {
            return Err(quarantine_register_refusal());
        }
        Ok(Replaced(Over::Judged(object)))
    }
}
