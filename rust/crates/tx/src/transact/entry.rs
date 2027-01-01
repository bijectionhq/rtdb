//! A transaction's metadata and its history entry (Pass B §3.4).
//!
//! A transaction's [`Metadata`] is what it changes beyond its rows: the definitions it sets, the scoped hold it takes or
//! releases. A record carries it beside its effects, never among them, and the head folds it ahead
//! of the record's rows, in that order.
//!
//! Its entry carries stored metadata as owner sections and the rest of its record as its [`TxBatch`].
//! Generation raises are transient and come from the selected request arm in that batch.
//! The leader
//! builds the sections from the staged write that resolved them ([`Metadata::sections`]), so a hold names its
//! publication row by the oid and iid that write keyed it at. Every reader of an entry takes the metadata back from the
//! sections ([`EntryBatch::read`]); a replay stages the record again and refuses an entry whose sections
//! differ from the ones its staging builds.

use std::sync::{Arc, LazyLock};
use prost::Message;
use rtdb_fold_persisted::history::InstantSeriesDelta;
use rtdb_series::instant::Edit;
use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};
use rtdb_fold_contract::scoped_hold::{ExpiresAt, HoldFloor, HoldRequest, PublicationRow, WrittenAt, ScopedHoldCommand};
use rtdb_fold_persisted::{
    history::{Addresses, DbHead, HoldChange, ScopedHoldEdit, OwnerCounterEdit, SetGlobals, StagingRootEdit, TableDefinitions, TrustRevocations},
    sections::{RowAddresses, TextEraseCorrections, TextWriteUpdates, TxBatch},
};
use rtdb_history::{Entry, Section, SectionFamily};
use rtdb_format::event::DecisionBinding;
use rtdb_storage_encoding::coord::{HOME_OWNER, Version};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry_step;

use super::{BranchTable, ResolvedTransact, TransactionRecord, is_family_erase, stated};
use crate::record_effect::Effect;
use crate::errors::invalid_record;
use rtdb_tx_contract::proto;
use crate::family::{self, array, cut, cut_of, entity_id, entity_id_of,
    kept_fields::{self, ReleaseFields, ReleaseRow, RetainFields, RetainRow, StepFields, StepRow}, required, table_of, table_ref, timestamp_of};

/// What one transaction changes beyond its rows (Pass B §3.4): the definitions it sets, in its own order, then the
/// scoped hold it takes or releases. The head folds it ahead of the transaction's rows, so a
/// definition takes effect at the transaction's start.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metadata {
    defines: Vec<(TableRef, BranchTable)>,
    hold: Option<HoldStep>,
    staging: Option<StagingRootEdit>,
    set_globals: Option<SetGlobals>,
    instant_series: Option<InstantSeriesDelta>,
    owner_counter_edit: Option<OwnerCounterEdit>,
}

/// The scoped hold a transaction takes or releases: `floor` is the history floor when it was decided, which bounds
/// from below the system time its basis reads.
#[derive(Clone, Debug, PartialEq)]
struct HoldStep {
    command: ScopedHoldCommand,
    observed_at: Timestamp,
    floor: HoldFloor,
}

impl Metadata {
    /// The definitions it sets, in the order it set them.
    pub fn defines(&self) -> &[(TableRef, BranchTable)] { &self.defines }

    pub fn is_empty(&self) -> bool {
        !self.has_stored_edits()
    }

    fn has_stored_edits(&self) -> bool {
        entry_step::metadata_has_stored_edits(
            self.has_non_staging_edits(),
            self.staging.is_some(),
        )
    }

    pub(crate) fn has_non_staging_edits(&self) -> bool {
        entry_step::metadata_has_non_staging(
            self.defines.is_empty(),
            self.hold.is_some(),
            self.set_globals.is_some(),
            self.instant_series.is_some(),
            self.owner_counter_edit.is_some(),
        )
    }

    pub fn owner_counter_edit(&self) -> Option<&OwnerCounterEdit> { self.owner_counter_edit.as_ref() }

    pub(super) fn set_owner_counter_edit(&mut self, edit: Option<OwnerCounterEdit>) {
        self.owner_counter_edit = edit;
    }

    pub fn instant_edits(&self) -> &[Edit] {
        self.instant_series.as_ref().map_or(&[], |delta| &delta.edits)
    }

    pub fn instant_units(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.instant_edits().iter().filter_map(Edit::units).flatten()
    }

    pub(super) fn set_instant_series(&mut self, version: Version, writes: &[rtdb_submit::submit::Write]) {
        let registrations: Vec<_> = writes.iter().filter_map(registered_series).collect();
        let edits: Vec<_> = writes.iter().filter_map(series_edit).collect();
        self.instant_series = entry_step::instant_series_delta_non_empty(registrations.is_empty(), edits.is_empty())
            .then_some(InstantSeriesDelta { version, registrations, edits });
    }

    pub(super) fn same_instant_series(&self, other: &Self) -> bool {
        self.instant_series == other.instant_series
    }

    pub fn sets_globals(&self) -> bool { self.set_globals.is_some() }

    pub(super) fn globals(&self) -> Option<&SetGlobals> { self.set_globals.as_ref() }

    pub(super) fn set_globals(&mut self, writes: &[rtdb_submit::submit::Write]) {
        let changes: std::collections::BTreeMap<_, _> = writes.iter().filter_map(|op| match op {
            rtdb_submit::submit::Write::SetGlobal { key, value_digest } => Some((key.clone(), *value_digest)),
            _ => None,
        }).collect();
        self.set_globals = entry_step::globals_after(self.set_globals.take(), changes.len(), SetGlobals(changes));
    }

    pub(super) fn staging(&self) -> Option<&StagingRootEdit> { self.staging.as_ref() }

    pub(super) fn settle_staging(&mut self, edit: StagingRootEdit) { self.staging = Some(edit); }

    /// The table of the row its hold names, which folding the hold keys into an oid and an iid.
    pub(crate) fn addressed_table(&self) -> Option<&TableRef> {
        match &self.hold.as_ref()?.command {
            ScopedHoldCommand::Retain(hold) => Some(&hold.publication.table),
            ScopedHoldCommand::Release { .. } => None,
        }
    }

    /// Sets `definition` of `table`, after the definitions it already sets.
    pub(crate) fn define(&mut self, table: TableRef, definition: BranchTable) {
        self.defines.push((table, definition));
    }

    /// Folds it into `head` at the head's cut: its definitions above the history floor `floor`, then its hold, keyed
    /// over `addresses`, the catalog of the write that carries it.
    pub(crate) fn fold(&self, head: &DbHead, floor: Timestamp, addresses: &Addresses<'_>) -> Result<DbHead> {
        let mut head = head.with_table_definitions(&self.defines, floor)?;
        if let Some(HoldStep { command, observed_at, floor }) = &self.hold {
            head = head.hold(command.clone(), *observed_at, *floor, Some(addresses))?;
        }
        if let Some(delta) = &self.instant_series {
            delta.require_cut(head.head())?;
            head = head.apply_instant_series_delta(delta)?;
        }
        self.fold_owner_sections(head)
    }

    fn fold_owner_sections(&self, mut head: DbHead) -> Result<DbHead> {
        if let Some(changes) = &self.set_globals {
            head = head.with_set_globals(changes)?;
        }
        let counter = self.owner_counter_edit().map(|edit| (edit.tenure.owner, edit));
        if let Some(edit) = entry_step::home_counter(counter, HOME_OWNER).map_err(|()| invalid_record())? {
            head = head.with_owner_counter_edit(edit)?;
        }
        Ok(head)
    }

    /// Its owners' sections as staging builds them, over the history floor `floor` of the head it stages over and
    /// `addresses`, the catalog of its write, which keys the publication row a hold names.
    pub(crate) fn sections(&self, floor: Timestamp, addresses: &Addresses<'_>) -> Result<MetadataSections> {
        Ok(MetadataSections {
            definitions: entry_step::definitions_at(floor, self.defines.clone())
                .map(|(floor, defines)| TableDefinitions { floor, defines }),
            hold: self.hold.as_ref()
                .map(|HoldStep { command, observed_at, floor }| ScopedHoldEdit::resolve(command, *observed_at, *floor, Some(addresses)))
                .transpose()?,
            staging: self.staging.clone(),
            set_globals: self.set_globals.clone(),
            instant_series: self.instant_series.clone(),
            owner_counter_edit: self.owner_counter_edit.clone(),
            text_erase: None,
            text_writes: None,
            row_addresses: None,
            routed: false,
        })
    }
}

impl Metadata {
    /// Its message in the tx outcome family, for a record that travels without its entry (a carried payload), or
    /// `None` when it changes nothing. Its definitions are their owner's section; a record does not
    /// carry the history floor its definitions were decided over, so their section records the least timestamp.
    pub(super) fn message(&self) -> Result<Option<proto::TransactionMetadata>> {
        if !self.has_stored_edits() {
            return Ok(None);
        }
        Ok(Some(self.message_fields()?))
    }

    fn message_fields(&self) -> Result<proto::TransactionMetadata> {
        Ok(proto::TransactionMetadata {
            definitions: entry_step::definitions_at(Timestamp::MIN, self.defines.clone())
                .map(|(floor, defines)| owner_section(&TableDefinitions { floor, defines }))
                .transpose()?,
            hold: self.hold.as_ref().map(HoldStep::message),
            publication_staging_edit: self.staging.as_ref().map(owner_section).transpose()?,
            set_globals: self.set_globals.as_ref().map(owner_section).transpose()?,
            instant_series: self.instant_series.as_ref().map(owner_section).transpose()?,
            owner_counter_edit: self.owner_counter_edit.as_ref().map(owner_section).transpose()?,
        })
    }

    pub(crate) fn submit_digest(&self) -> Result<Option<[u8; 32]>> {
        use sha2::{Digest, Sha256};

        if !self.has_stored_edits() {
            return Ok(None);
        }
        let metadata = self.message_fields()?.encode_to_vec();
        let mut digest = Sha256::new();
        digest.update(b"rtdb/submit-metadata/v1\0");
        digest.update((metadata.len() as u64).to_be_bytes());
        digest.update(metadata);
        Ok(Some(digest.finalize().into()))
    }

    /// The metadata [`Metadata::message`] carried, refusing a message that changes nothing (a record that changes
    /// nothing carries none) and definitions recorded over a history floor.
    pub(super) fn of_message(message: proto::TransactionMetadata) -> Result<Self> {
        let defines = match message.definitions {
            Some(section) => {
                let TableDefinitions { floor, defines } = owner_section_of(section)?;
                entry_step::carried_definitions(floor.0, Timestamp::MIN.0, defines)
                    .map_err(|()| family::invalid("A record's definitions carry no history floor"))?
            }
            None => Vec::new(),
        };
        let metadata = Self {
            defines,
            hold: message.hold.map(HoldStep::of_message).transpose()?,
            staging: message.publication_staging_edit.map(owner_section_of).transpose()?,
            set_globals: message.set_globals.map(owner_section_of).transpose()?,
            instant_series: message.instant_series.map(owner_section_of).transpose()?,
            owner_counter_edit: message.owner_counter_edit.map(owner_section_of).transpose()?,
        };
        if metadata.is_empty() {
            return Err(family::invalid("A record's metadata message changes nothing"));
        }
        Ok(metadata)
    }
}

impl HoldStep {
    fn matches_edit(&self, edit: &ScopedHoldEdit) -> bool {
        let same_command = match (&self.command, &edit.change) {
            (ScopedHoldCommand::Retain(hold), HoldChange::Retain { request, .. }) => hold == request,
            (ScopedHoldCommand::Release { id, owner }, HoldChange::Release { id: other, owner: issuer }) =>
                id == other && owner == issuer,
            (ScopedHoldCommand::Retain(_), HoldChange::Release { .. })
            | (ScopedHoldCommand::Release { .. }, HoldChange::Retain { .. }) => false,
        };
        entry_step::same_hold_step((self.observed_at.0, edit.observed_at.0), (self.floor.0.0, edit.floor.0.0), same_command)
    }

    fn message(&self) -> proto::HoldStep {
        let command = match &self.command {
            ScopedHoldCommand::Retain(hold) => proto::hold_step::Command::Retain(kept_fields::hold_retain_message(RetainRow {
                id: hold.id.to_vec(), owner: hold.owner.to_vec(), basis: cut(hold.basis),
                valid_at: hold.valid_at.0, expires_at: hold.expires_at.0.0,
                table: table_ref(&hold.publication.table), row: entity_id(&hold.publication.id),
                publication_written: cut(hold.publication_written.0),
            })),
            ScopedHoldCommand::Release { id, owner } => proto::hold_step::Command::Release(kept_fields::hold_release_message(ReleaseRow {
                id: id.to_vec(), owner: owner.to_vec(),
            })),
        };
        kept_fields::hold_step_message(StepRow { observed_at: self.observed_at.0, floor: self.floor.0.0, command })
    }

    fn of_message(step: proto::HoldStep) -> Result<Self> {
        let StepFields { observed_at, floor, command } = kept_fields::hold_step(step);
        let command = match required(command, "a scoped hold's command")? {
            proto::hold_step::Command::Retain(hold) => {
                let RetainFields { id, owner, basis, valid_at, expires_at, table, row, publication_written } = kept_fields::hold_retain(hold);
                ScopedHoldCommand::Retain(HoldRequest {
                    id: array(required(id, "a hold's id")?, "hold id")?,
                    owner: array(required(owner, "a hold's owner")?, "hold owner")?,
                    basis: cut_of(basis)?,
                    valid_at: timestamp_of(valid_at, "a hold's valid time")?,
                    expires_at: ExpiresAt(timestamp_of(expires_at, "a hold's expiry")?),
                    publication: PublicationRow { table: table_of(table)?, id: entity_id_of(row)? },
                    publication_written: WrittenAt(cut_of(publication_written)?),
                })
            }
            proto::hold_step::Command::Release(release) => {
                let ReleaseFields { id, owner } = kept_fields::hold_release(release);
                ScopedHoldCommand::Release {
                    id: array(required(id, "a released hold's id")?, "hold id")?,
                    owner: array(required(owner, "a released hold's owner")?, "hold owner")?,
                }
            }
        };
        Ok(Self {
            command,
            observed_at: timestamp_of(observed_at, "a hold's observation time")?,
            floor: HoldFloor(timestamp_of(floor, "a hold's history floor")?),
        })
    }
}

/// `value` as its owner frames it: its family, its schema identity and its bytes.
pub(super) fn owner_section<S: Schema>(value: &S) -> Result<proto::OwnerSection> {
    Ok(proto::OwnerSection {
        family: Some(S::NAME.to_owned()), schema: Some(S::ID.0.to_vec()), body: Some(value.encode()?),
    })
}

/// The value [`owner_section`] framed, read by its owner, which refuses a schema it cannot read.
pub(super) fn owner_section_of<S: Schema>(section: proto::OwnerSection) -> Result<S> {
    Framed::from_parts(
        required(section.family, "an owner section's family")?,
        SchemaId(array(required(section.schema, "an owner section's schema")?, "schema id")?),
        required(section.body, "an owner section's bytes")?,
    ).decode()
}

/// The owner sections of one transaction's [`Metadata`], in the order the head folds them, as the staged write that
/// resolved it built them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetadataSections {
    definitions: Option<TableDefinitions>,
    hold: Option<ScopedHoldEdit>,
    staging: Option<StagingRootEdit>,
    set_globals: Option<SetGlobals>,
    instant_series: Option<InstantSeriesDelta>,
    owner_counter_edit: Option<OwnerCounterEdit>,
    pub(super) text_erase: Option<TextEraseCorrections>,
    pub(super) text_writes: Option<TextWriteUpdates>,
    /// The payload-free addresses of the row events it wrote (SHARD-v2 R61), authored only by a database of shards.
    pub(super) row_addresses: Option<RowAddresses>,
    pub(super) routed: bool,
}

/// Staging and replay share the same owner sections.
/// A batch with no edits needs no allocation or reference count.
#[derive(Clone, Debug)]
pub(crate) struct SharedSections(Option<Arc<MetadataSections>>);

impl std::ops::Deref for SharedSections {
    type Target = MetadataSections;

    fn deref(&self) -> &Self::Target {
        static EMPTY: LazyLock<MetadataSections> = LazyLock::new(MetadataSections::default);
        match &self.0 {
            Some(sections) => sections,
            None => &EMPTY,
        }
    }
}

impl SharedSections {
    pub(super) fn is_empty(&self) -> bool { self.0.is_none() }

    pub(super) fn edits(&mut self) -> Option<&mut MetadataSections> { self.0.as_mut().map(Arc::make_mut) }
}

impl MetadataSections {
    pub(super) fn shared(self) -> SharedSections {
        let share = entry_step::share_sections(self.row_addresses.is_some(), self.only_addresses());
        SharedSections(share.then(|| Arc::new(self)))
    }

    /// True for a plain batch, including one that carries its local row slots.
    pub(super) fn only_addresses(&self) -> bool {
        let Self {
            definitions, hold, staging, set_globals, instant_series, owner_counter_edit,
            text_erase, text_writes, row_addresses: _, routed,
        } = self;
        let other = entry_step::metadata_has_non_staging(
            definitions.is_none(), hold.is_some(), set_globals.is_some(), instant_series.is_some(), owner_counter_edit.is_some(),
        );
        let stored = entry_step::metadata_has_stored_edits(other, staging.is_some());
        entry_step::only_addresses(stored, text_erase.is_some(), text_writes.is_some(), *routed)
    }

    pub(super) fn routed(
        text_erase: Option<TextEraseCorrections>, text_writes: Option<TextWriteUpdates>, row_addresses: Option<RowAddresses>,
    ) -> Self {
        Self { text_erase, text_writes, row_addresses, routed: true, ..Self::default() }
    }

    /// The history floor the definitions were decided over, if the transaction sets any.
    pub(crate) fn floor(&self) -> Option<Timestamp> { self.definitions.as_ref().map(|definitions| definitions.floor) }

    /// Replay takes the signed slots from the entry and folds them directly into the head.
    /// Check that copy at this commit alongside the sections that replay rebuilt.
    pub(super) fn agrees_with_replay(&self, staged: &Self, folded: &DbHead) -> bool {
        let Some(signed) = &self.row_addresses else { return self == staged };
        let Self {
            definitions, hold, staging, set_globals, instant_series, owner_counter_edit,
            text_erase, text_writes, row_addresses, routed,
        } = staged;
        let at = folded.head().basis.version();
        let is_folded = folded.index().row_addresses(at..=at).next() == Some(signed);
        entry_step::addresses_folded(row_addresses.is_some(), is_folded)
            && definitions == &self.definitions && hold == &self.hold && staging == &self.staging
            && set_globals == &self.set_globals && instant_series == &self.instant_series
            && owner_counter_edit == &self.owner_counter_edit && text_erase == &self.text_erase
            && text_writes == &self.text_writes && *routed == self.routed
    }

    /// The history floor of a definition and the keyed publication address belong to the staged sections alone.
    fn agrees_with_metadata(&self, metadata: &Metadata) -> bool {
        let Metadata { defines, hold, staging, set_globals, instant_series, owner_counter_edit } = metadata;
        let stored = self.definitions.as_ref().map_or(&[][..], |section| section.defines.as_slice());
        let same_step = hold.as_ref().zip(self.hold.as_ref()).is_some_and(|(step, edit)| step.matches_edit(edit));
        entry_step::metadata_agrees(
            stored == defines.as_slice(), entry_step::hold_agrees(hold.is_some(), self.hold.is_some(), same_step),
            &self.staging == staging, &self.set_globals == set_globals,
            &self.instant_series == instant_series, &self.owner_counter_edit == owner_counter_edit,
        )
    }

    fn metadata(&self) -> Metadata {
        Metadata {
            defines: self.definitions.as_ref().map(|section| section.defines.clone()).unwrap_or_default(),
            hold: self.hold.as_ref().map(|edit| HoldStep { command: edit.command(), observed_at: edit.observed_at, floor: edit.floor }),
            staging: self.staging.clone(),
            set_globals: self.set_globals.clone(),
            instant_series: self.instant_series.clone(),
            owner_counter_edit: self.owner_counter_edit.clone(),
        }
    }

    fn encode_primary_sections(&self, sections: &mut Vec<Section>) -> Result<()> {
        push_section(sections, self.definitions.as_ref())?;
        push_section(sections, self.hold.as_ref())?;
        push_section(sections, self.staging.as_ref())?;
        push_section(sections, self.instant_series.as_ref())?;
        push_section(sections, self.set_globals.as_ref())
    }

    fn encode_aux_sections(&self, sections: &mut Vec<Section>) -> Result<()> {
        push_section(sections, self.owner_counter_edit.as_ref())?;
        push_section(sections, self.text_erase.as_ref())?;
        push_section(sections, self.text_writes.as_ref())?;
        push_section(sections, self.row_addresses.as_ref())
    }

    fn encode(&self) -> Result<Vec<Section>> {
        let owners = [
            self.definitions.is_some(), self.hold.is_some(), self.staging.is_some(), self.instant_series.is_some(),
            self.set_globals.is_some(), self.owner_counter_edit.is_some(), self.text_erase.is_some(),
            self.text_writes.is_some(), self.row_addresses.is_some(),
        ].into_iter().filter(|present| *present).count();
        // The batch follows these sections, preceded by its decision binding when present.
        let mut sections = Vec::with_capacity(owners + 2);
        self.encode_primary_sections(&mut sections)?;
        self.encode_aux_sections(&mut sections)?;
        Ok(sections)
    }

    fn from_entry(entry: &Entry) -> Result<Self> {
        Ok(Self {
            definitions: entry.decode_section()?,
            hold: entry.decode_section()?,
            staging: entry.decode_section()?,
            set_globals: entry.decode_section()?,
            instant_series: entry.decode_section()?,
            owner_counter_edit: entry.decode_section()?,
            text_erase: entry.decode_section()?,
            text_writes: entry.decode_section()?,
            row_addresses: entry.decode_section()?,
            routed: false,
        })
    }
}

impl ResolvedTransact {
    fn check_erasure_marker_effects(&self) -> Result<()> {
        // Only a selected adapter erase writes local markers. A family resolution
        // authenticates the issuer, position and exact digest list in its own ticket.
        let has_marker = self.effects.iter().any(puts_marker);
        let has_family = self.effects.iter().any(is_family_erase);
        if !entry_step::marker_put_admitted(self.adapter_frame.is_some(), has_marker) { return Err(invalid_record()); }
        if !entry_step::family_erase_admitted(has_family, self.is_family_erase_resolution()) { return Err(invalid_record()); }
        Ok(())
    }

    fn check_owed_effects(&self) -> Result<()> {
        let closed_empty = crate::record_effect::closed_by(&self.effects).is_empty();
        // Only an adapter batch that closes a unit leaves rows to later records. Its replay checks which of them it names
        // itself ([`rtdb_query::erase::parts::names_only_changed`]).
        let owed = self.effects.iter().filter(|effect| matches!(effect, Effect::RowsOwed { .. })).count();
        if !entry_step::rows_owed_admitted(owed, self.adapter_frame.is_some(), closed_empty) {
            return Err(invalid_record());
        }
        Ok(())
    }

    /// Checks every owner section the record carries beside its batch against the decision it records.
    pub(super) fn check_owner_sections(&self) -> Result<()> {
        self.check_erasure_marker_effects()?;
        self.check_owed_effects()?;
        if let Some(delta) = &self.metadata.instant_series {
            delta.require_cut(self.receipt.timed_cut())?;
        }
        if !entry_step::qualifiers_admitted(
            self.metadata.instant_series.is_some(), self.adapter_frame.is_some(),
            matches!(self.receipt.outcome, super::Outcome::Refused { .. }),
            self.receipt.decision.is_some(), self.decision_outcome().is_some(),
        ) {
            return Err(invalid_record());
        }
        Ok(())
    }

    /// The commitment this decision's frame header signs, so that a reply can prove the outcome it states
    /// ([`rtdb_submit::submit::decision`]). `None` for a decision that carries no binding, which no caller is answered with
    /// evidence of. A binding on anything but a recorded typed outcome is refused.
    pub(crate) fn decision_commitment(&self) -> Result<Option<[u8; 32]>> {
        stated::stated(
            self.receipt.decision.as_ref(), &self.receipt.key, self.decision_outcome(),
            rtdb_submit::submit::decision::commitment,
        ).map_err(|stated::Uncommitted| invalid_record())
    }

    /// The recorded typed outcome, `None` for any other transaction.
    fn decision_outcome(&self) -> Option<rtdb_submit::submit::decision::Outcome<'_>> {
        use rtdb_submit::submit::{Evidence, decision::{Outcome, RefusalClass}};

        match &self.receipt.adapter {
            Some(evidence @ Evidence::Applied { .. }) => Some(Outcome::Applied {
                evidence,
            }),
            Some(Evidence::Refused(cause)) => RefusalClass::of(cause).map(Outcome::Refused),
            Some(Evidence::Validated { .. } | Evidence::Unrecorded(_)) | None => None,
        }
    }

    /// Fresh recording and reopening select the same non-refused application events.
    pub(super) fn carries_application_events(&self) -> bool {
        entry_step::application_events(
            matches!(self.receipt.outcome, super::Outcome::Refused { .. }),
            !self.metadata.instant_edits().is_empty(),
            || self.effects.iter().any(|effect| super::db_writer::application_event_table(effect).is_some()),
        )
    }

}

impl ResolvedTransact {
    pub fn staging_settlement(&self) -> Option<&StagingRootEdit> { self.metadata.staging() }

    /// The only staging edit allowed by a non-Publish closing decision.
    pub(crate) fn has_erasure_staging_release(&self) -> bool {
        self.staging_settlement().is_some_and(|edit| {
            entry_step::erasure_release(
                edit.decision_time().is_some(), edit.predecessor.charged_bytes(), edit.next.charged_bytes(),
                edit.next.release_ledger().is_some(), edit.next.release_ledger() != edit.predecessor.release_ledger(),
                || !crate::record_effect::closed_by(&self.effects).is_empty(),
            )
        })
    }

    /// Finalizes the staged root after the selected effects have named the units they close.
    /// Returns the metadata sections of the settled record, which [`Self::settled_entry`] encodes.
    pub(crate) fn settle_erased_staging(&mut self, entry: &Entry, edit: StagingRootEdit) -> Result<MetadataSections> {
        let mut metadata = MetadataSections::from_entry(entry)?;
        metadata.staging = Some(edit.clone());
        self.metadata.settle_staging(edit);
        if let Some(bytes) = &mut self.adapter_frame {
            let mut frame = crate::adapter::SubmitFrame::decode(bytes)?;
            frame.set_metadata_digest(self.metadata.submit_digest()?);
            *bytes = frame.encode()?;
            self.opened.reframe();
            self.receipt.adapter = Some(frame.evidence(rtdb_submit::submit::batch_digest(bytes)));
        }
        Ok(metadata)
    }

    /// The settled record's entry, with the sections of `entry` that lie outside transaction metadata.
    pub(crate) fn settled_entry(&self, metadata: &MetadataSections, entry: &Entry) -> Result<Entry> {
        let rebuilt = encode_tx_entry(self, metadata)?;
        let mut sections = rebuilt.sections().to_vec();
        for section in entry.sections() {
            if rebuilt.section(section.family()).is_none() {
                sections.push(section.clone());
            }
        }
        Entry::new(sections)
    }
}

impl TransactionRecord {
    /// The transaction as a record carries it without an entry of its own: its message, and beside it the owner sections that
    /// the message leaves out. Only a test writes this form.
    #[cfg(test)]
    pub(crate) fn carried_payload(&self) -> Result<rtdb_format_keys::log_record::TransactionPayload> {
        let Self::Tx(tx) = self;
        tx.check_owner_sections()?;
        let mut sections = Vec::new();
        let mut record = tx.clone();
        if let Some(binding) = record.receipt.decision.take() {
            sections.push(Framed::encode(&DecisionBinding(binding.to_bytes()))?);
        }
        let payload = Self::Tx(record).encode()?;
        Ok(rtdb_format_keys::log_record::TransactionPayload { payload: payload.to_vec(), sections })
    }

    /// The transaction of a record that carries its message, and beside it the owner sections that the message leaves out.
    pub fn from_carried(carried: rtdb_format_keys::log_record::TransactionPayloadRef<'_>) -> Result<Self> {
        let Self::Tx(mut tx) = Self::decode(carried.payload).map_err(carried_refusal)?;
        let entry = Entry::new(carried.sections.to_vec())?;
        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_submit::submit::decision::Binding::from_bytes(&binding.0));
        if let Some(section) = carried.sections.iter().find(|section| is_foreign(section)) {
            return Err(Anomaly::from_code(rtdb_value::errors::BEHIND_SCHEMA,
                format!("Unknown section {} beside a carried transaction", section.family())));
        }
        tx.check_owner_sections()?;
        Ok(Self::Tx(tx))
    }

    /// The entry this record appends, `sections` the owner sections the staged write that resolved it built of its
    /// metadata: those sections, then the record without its metadata as its batch. The sections must carry exactly the
    /// record's metadata.
    pub fn entry(&self, sections: &MetadataSections) -> Result<Entry> {
        let Self::Tx(tx) = self;
        encode_tx_entry(tx, sections)
    }
}

/// A payload that an extension wrote keeps its own refusal. Any other error says that the payload is no transaction.
fn carried_refusal(error: Anomaly) -> Anomaly {
    entry_step::carried_error(error.code == rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED, error)
        .unwrap_or_else(|| Anomaly::from_code(crate::errors::CARRIED_INVALID, "A carried payload must be one resolved transaction"))
}

/// Whether no reader here knows a section that stands beside a carried payload.
fn is_foreign(section: &Section) -> bool {
    !SectionFamily::of(section.family()).is_some_and(SectionFamily::stands_beside_payload)
}

fn push_section<T: Schema>(sections: &mut Vec<Section>, section: Option<&T>) -> Result<()> {
    if let Some(section) = section { sections.push(Framed::encode(section)?); }
    Ok(())
}

/// The table of an instant series that a write defines.
fn registered_series(write: &rtdb_submit::submit::Write) -> Option<TableRef> {
    match write {
        rtdb_submit::submit::Write::Define { def, .. } if def.instant_series() => Some(def.table.table_ref()),
        _ => None,
    }
}

fn series_edit(write: &rtdb_submit::submit::Write) -> Option<Edit> {
    match write {
        rtdb_submit::submit::Write::InstantSeries(edit) => Some(edit.clone()),
        _ => None,
    }
}

fn puts_marker(effect: &Effect) -> bool {
    matches!(effect, Effect::Put { table, .. } if crate::erased_units::is_marker_table(table))
}

pub(crate) fn encode_tx_entry(tx: &ResolvedTransact, sections: &MetadataSections) -> Result<Entry> {
    tx.check_owner_sections()?;
    if !sections.agrees_with_metadata(&tx.metadata) {
        return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections must carry its record's metadata"));
    }
    let mut entry = sections.encode()?;
    if let Some(binding) = tx.receipt.decision {
        entry.push(Framed::encode(&DecisionBinding(binding.to_bytes()))?);
    }
    let batch = TxBatch { record: super::outcome::record_for_entry(tx)?, objects: Vec::new() };
    entry.push(Framed::encode(&batch)?);
    let entry = Entry::new(entry)?;
    // An opening takes the metadata from these sections. A plain batch carries none, and each lookup finds nothing.
    let mut read = MetadataSections::from_entry(&entry)?;
    read.routed = sections.routed;
    if read != *sections {
        return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections must read back as they were written"));
    }
    Ok(entry)
}

/// A batch carried by a continuing entry.
#[derive(Debug)]
pub enum EntryBatch {
    Application(ResolvedTransact),
    Trust(TrustRevocations),
}

impl EntryBatch {
    /// Reads the batch, preserving application metadata from the owner sections for replay's staging check.
    pub fn read(entry: &Entry) -> Result<Option<Self>> {
        Self::read_with_trust_admission(entry, || Ok(()))
    }

    fn check_no_orphan_qualifiers(entry: &Entry) -> Result<()> {
        let orphan = entry_step::orphan_qualifier_without_batch(
            entry.section(InstantSeriesDelta::NAME).is_some(),
            entry.section(OwnerCounterEdit::NAME).is_some(),
            entry.section(DecisionBinding::NAME).is_some(),
        );
        if orphan {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An owner qualifier section requires its transaction batch"));
        }
        Ok(())
    }

    fn open_application_batch(entry: &Entry, batch: TxBatch) -> Result<ResolvedTransact> {
        let TransactionRecord::Tx(mut tx) = TransactionRecord::from_batch_record(batch.record)?;
        if tx.metadata.has_stored_edits() {
            return Err(invalid_record());
        }
        let sections = MetadataSections::from_entry(entry)?;
        tx.metadata = sections.metadata();
        if let Some(frame) = tx.submit_frame()? {
            frame.check_metadata_digest(tx.metadata.submit_digest()?)?;
        }
        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_submit::submit::decision::Binding::from_bytes(&binding.0));
        tx.check_owner_sections()?;
        tx.appended = Some(sections.shared());
        Ok(tx)
    }

    pub(crate) fn read_with_trust_admission(
        entry: &Entry, admit_trust: impl FnOnce() -> Result<()>,
    ) -> Result<Option<Self>> {
        Self::check_gate(entry)?;
        let Some(batch) = entry.decode_section::<TxBatch>()? else {
            Self::check_no_orphan_qualifiers(entry)?;
            return Ok(None);
        };
        let restored = entry.section(rtdb_history::lineage::Restored::NAME).is_some();
        match entry_step::batch_route(restored, has_trust_authority(&batch)) {
            entry_step::BatchRoute::InvalidRestore => Err(invalid_record()),
            entry_step::BatchRoute::Trust => {
                admit_trust()?;
                Ok(Some(Self::Trust(open_trust_batch(entry, &batch)?)))
            }
            entry_step::BatchRoute::Application => Ok(Some(Self::Application(Self::open_application_batch(entry, batch)?))),
        }
    }

    fn check_gate(entry: &Entry) -> Result<()> {
        match entry_step::entry_section_gate(entry.section("rtdb.fold.AnchorAttempts").is_some()) {
            entry_step::EntrySectionGate::ExtensionUnsupported => Err(rtdb_format_keys::log_record::extension_unsupported()),
            entry_step::EntrySectionGate::Ok => Ok(()),
        }
    }
}

/// A trust-only batch has no request, receipt, application effects or referenced objects.
pub fn trust_only_entry(edit: &TrustRevocations) -> Result<Entry> {
    let record = proto::TransactionRecord {
        authority: Some(proto::TransactionAuthority {
            trust_revocations: Some(super::outcome::trust_message(edit)),
        }),
        ..Default::default()
    };
    Entry::single(&TxBatch { record, objects: Vec::new() })
}

/// Recognizes the trust payload framing so positioned replay can supply its predecessor before opening the owner payload.
pub(crate) fn has_trust_batch(entry: &Entry) -> Result<bool> {
    Ok(entry.decode_section::<TxBatch>()?.as_ref().is_some_and(has_trust_authority))
}

/// Identifies the canonical trust carrier for the writer's queue and append classification.
pub fn is_trust_only_entry(entry: &Entry) -> Result<bool> {
    let Some(batch) = entry.decode_section::<TxBatch>()? else { return Ok(false); };
    if !has_trust_authority(&batch) { return Ok(false); }
    open_trust_batch(entry, &batch)?;
    Ok(true)
}

fn has_trust_authority(batch: &TxBatch) -> bool {
    entry_step::trust_carrier(batch.record.authority.is_some(), batch.record.fingerprint.is_some())
}

fn open_trust_batch(entry: &Entry, batch: &TxBatch) -> Result<TrustRevocations> {
    let rows = batch.record.authority.as_ref().and_then(|authority| authority.trust_revocations.clone()).ok_or_else(invalid_record)?;
    let edit = super::outcome::trust_of(rows)?;
    entry_step::canonical_trust(&trust_only_entry(&edit)? == entry, edit).map_err(|()| invalid_record())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_metadata_checks_keep_definition_order_and_the_full_hold_request() {
        use rtdb_fold_contract::scoped_hold::PublicationAddress;
        use rtdb_storage_encoding::{coord::Cut, id::{EntityId, Iid}};

        let request = HoldRequest {
            id: [1; 16], owner: [2; 32], basis: Cut::new([3; 16], 4), valid_at: Timestamp(5),
            expires_at: ExpiresAt(Timestamp(20)), publication_written: WrittenAt(Cut::new([3; 16], 2)),
            publication: PublicationRow { table: TableRef::new("app", "docs"), id: EntityId::Binary(vec![4, 5]) },
        };
        let mut sections = MetadataSections {
            definitions: Some(TableDefinitions {
                floor: Timestamp(7),
                defines: vec![
                    (TableRef::new("app", "b"), BranchTable::default()),
                    (TableRef::new("app", "a"), BranchTable::default()),
                ],
            }),
            hold: Some(ScopedHoldEdit {
                observed_at: Timestamp(8), floor: HoldFloor(Timestamp(1)),
                change: HoldChange::Retain { request, address: PublicationAddress { table: 5, iid: Iid([6; 16]) } },
            }),
            set_globals: Some(SetGlobals([(b"global".to_vec(), [9; 32])].into())),
            ..Default::default()
        };
        let metadata = sections.metadata();
        let encoded = sections.encode().unwrap();
        assert!(encoded.capacity() >= encoded.len() + 2);
        assert_eq!(encoded.len(), 3);
        let carried = owner_section(sections.set_globals.as_ref().unwrap()).unwrap();
        assert_eq!(carried.family.as_deref(), Some(encoded[2].family()));
        assert_eq!(carried.schema.as_deref(), Some(encoded[2].schema().0.as_slice()));
        assert_eq!(carried.body.as_deref(), Some(encoded[2].bytes()));
        assert_eq!(owner_section_of::<SetGlobals>(carried).unwrap(), *metadata.globals().unwrap());
        assert!(sections.agrees_with_metadata(&metadata));
        sections.definitions.as_mut().unwrap().floor = Timestamp(9);
        let Some(ScopedHoldEdit { change: HoldChange::Retain { address, .. }, .. }) = &mut sections.hold else {
            panic!()
        };
        address.table += 1;
        assert!(sections.agrees_with_metadata(&metadata));
        sections.definitions.as_mut().unwrap().defines.reverse();
        assert!(!sections.agrees_with_metadata(&metadata));
        sections.definitions.as_mut().unwrap().defines.reverse();
        sections.hold.as_mut().unwrap().floor = HoldFloor(Timestamp(0));
        assert!(!sections.agrees_with_metadata(&metadata));
        sections.hold.as_mut().unwrap().change = HoldChange::Release { id: [1; 16], owner: [2; 32] };
        sections.hold.as_mut().unwrap().floor = HoldFloor(Timestamp(1));
        assert!(!sections.agrees_with_metadata(&metadata));
        let release = sections.metadata();
        assert!(sections.agrees_with_metadata(&release));
        sections.set_globals = None;
        assert!(!sections.agrees_with_metadata(&release));
        sections.hold.as_mut().unwrap().change = HoldChange::Release { id: [1; 16], owner: [8; 32] };
        assert!(!release.hold.as_ref().unwrap().matches_edit(sections.hold.as_ref().unwrap()));
        assert!(MetadataSections::default().agrees_with_metadata(&Metadata::default()));
    }

    #[test]
    fn empty_sections_need_no_owner_and_routed_records_never_qualify_as_plain() {
        let mut empty = MetadataSections::default().shared();
        assert!(empty.is_empty());
        assert!(empty.only_addresses());
        assert!(empty.edits().is_none());
        assert!(std::ptr::eq(&*empty, &*MetadataSections::default().shared()));
        let routed = MetadataSections::routed(None, None, None).shared();
        assert!(!routed.is_empty());
        assert!(!routed.only_addresses());
    }

    #[test]
    fn a_rebound_commit_keeps_the_original_signed_addresses_intact() {
        let addresses = |version| {
            let slot = rtdb_fold_persisted::sections::RowSlot {
                table: TableRef::new("app", "records"), writer_receipt: [7; 32],
            };
            RowAddresses::from_local_slots([1; 16], Version(version), vec![slot]).unwrap()
        };
        let original = MetadataSections { row_addresses: Some(addresses(1)), ..Default::default() }.shared();
        let mut rebound = original.clone();
        assert!(original.only_addresses());
        assert!(!original.is_empty());
        assert!(std::ptr::eq(&*original, &*rebound));
        rebound.edits().unwrap().row_addresses = Some(addresses(2));
        assert_eq!(original.row_addresses.as_ref().unwrap().version(), Version(1));
        assert_eq!(rebound.row_addresses.as_ref().unwrap().version(), Version(2));
    }
}
