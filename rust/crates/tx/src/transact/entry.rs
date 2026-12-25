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

use prost::Message;
use rtdb_fold_persisted::history::InstantSeriesDelta;
use rtdb_typed::instant::Edit;
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_fold_persisted::{
    history::held_copies_step::HeldCopiesStep,
    history::{Addresses, DbHead, FenceEdits, GenerationFloorSection, ScopedHoldEdit, OwnerCounterEdit, ReactionRetirements, SetGlobals, StagingRootEdit, TableDefinitions, TrustRevocations},
    history::custody_edep::{CustodyEdep, EdepHeadRestore},
    scoped_hold::{ExpiresAt, HoldFloor, HoldRequest, PublicationRow, WrittenAt, ScopedHoldCommand},
    sections::{RowAddresses, TextEraseCorrections, TextWriteUpdates, TxBatch},
};
use rtdb_history::{Entry, Section, SectionFamily};
use rtdb_format::event::{DecisionBinding, EventAdmission};
use rtdb_typed::generation_floor::GenerationFloors;
use rtdb_value::{coord::{HOME_OWNER, Version}, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry_step;

use super::{BranchTable, ResolvedTransact, TransactionRecord, stated};
use crate::record_effect::Effect;
use crate::errors::invalid_record;
use crate::family::{self, array, cut, cut_of, entity_id, entity_id_of,
    kept_fields::{self, ReleaseFields, ReleaseRow, RetainFields, RetainRow, StepFields, StepRow}, proto, required, table_of, table_ref, timestamp_of};

/// What one transaction changes beyond its rows (Pass B §3.4): the definitions it sets, in its own order, then the
/// scoped hold it takes or releases. The head folds it ahead of the transaction's rows, so a
/// definition takes effect at the transaction's start.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metadata {
    defines: Vec<(TableRef, BranchTable)>,
    hold: Option<HoldStep>,
    staging: Option<StagingRootEdit>,
    generation_floors: Option<GenerationFloors>,
    fence_edits: Option<FenceEdits>,
    set_globals: Option<SetGlobals>,
    instant_series: Option<InstantSeriesDelta>,
    owner_counter_edit: Option<OwnerCounterEdit>,
    custody_edep: Option<CustodyEdep>,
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
        entry_step::metadata_is_empty(self.has_stored_edits(), self.generation_floors.is_some())
    }

    // The applied branch and request bind the raises even when there are no owner sections.
    fn has_stored_edits(&self) -> bool {
        entry_step::metadata_has_stored_edits(
            self.has_non_staging_edits(),
            self.staging.is_some(),
            self.custody_edep.is_some(),
        )
    }

    pub(crate) fn has_non_staging_edits(&self) -> bool {
        entry_step::metadata_has_non_staging(
            self.defines.is_empty(),
            self.hold.is_some(),
            self.fence_edits.is_some(),
            self.set_globals.is_some(),
            self.instant_series.is_some(),
            self.owner_counter_edit.is_some(),
        )
    }

    pub(super) fn set_custody_edep(&mut self, cover: Option<u64>, effects: &[Effect]) {
        self.custody_edep = cover
            .filter(|_| entry_step::custody_edep_applicable(writes_edep(effects), self.instant_edits().is_empty()))
            .map(CustodyEdep);
    }

    pub fn generation_floors(&self) -> Option<&GenerationFloors> {
        self.generation_floors.as_ref()
    }

    pub(super) fn set_generation_floors(&mut self, floors: GenerationFloors) {
        self.generation_floors = (!floors.is_empty()).then_some(floors);
    }

    pub(super) fn check_generation_floors(&self, ops: &[rtdb_typed::submit::Mutation]) -> Result<()> {
        let expected = GenerationFloors::of_arm(ops);
        if self.generation_floors() != (!expected.is_empty()).then_some(&expected) {
            return Err(invalid_record());
        }
        Ok(())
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

    pub(super) fn set_instant_series(&mut self, version: Version, writes: &[rtdb_typed::submit::Write]) {
        use rtdb_typed::submit::Write;
        let mut registrations = Vec::new();
        let mut edits = Vec::new();
        for write in writes {
            match write {
                Write::Define { def, .. } if def.instant_series() => registrations.push(def.table.table_ref()),
                Write::InstantSeries(edit) => edits.push(edit.clone()),
                _ => {}
            }
        }
        self.instant_series = entry_step::instant_series_delta_non_empty(registrations.is_empty(), edits.is_empty())
            .then_some(InstantSeriesDelta { version, registrations, edits });
    }

    pub(super) fn same_instant_series(&self, other: &Self) -> bool {
        self.instant_series == other.instant_series
    }

    pub fn sets_globals(&self) -> bool { self.set_globals.is_some() }

    pub(super) fn globals(&self) -> Option<&SetGlobals> { self.set_globals.as_ref() }

    pub(super) fn set_globals(&mut self, writes: &[rtdb_typed::submit::Write]) {
        let changes: std::collections::BTreeMap<_, _> = writes.iter().filter_map(|op| match op {
            rtdb_typed::submit::Write::SetGlobal { key, value_digest } => Some((key.clone(), *value_digest)),
            _ => None,
        }).collect();
        if !changes.is_empty() {
            self.set_globals = Some(SetGlobals(changes));
        }
    }

    pub fn fence_edits(&self) -> Option<&FenceEdits> { self.fence_edits.as_ref() }

    pub fn with_fence_edits(mut self, edits: FenceEdits) -> Self {
        self.fence_edits = Some(edits);
        self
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
        if let Some(raised) = self.generation_floors() {
            head = head.with_generation_floors(raised);
        }
        if let Some(edits) = self.fence_edits() {
            let folded = edits.fold(head.fence_floors(), head.head().basis.version())?;
            head = head.with_fence_floors(folded.register);
        }
        if let Some(delta) = &self.instant_series {
            delta.require_cut(head.head())?;
            head = head.apply_instant_series_delta(delta)?;
        }
        if let Some(changes) = &self.set_globals {
            head = head.with_set_globals(changes)?;
        }
        if let Some(edit) = &self.owner_counter_edit {
            if edit.tenure.owner != HOME_OWNER { return Err(invalid_record()); }
            head = head.with_owner_counter_edit(edit)?;
        }
        if let Some(stamp) = &self.custody_edep {
            head = head.with_custody_edep(stamp)?;
        }
        Ok(head)
    }

    /// Its owners' sections as staging builds them, over the history floor `floor` of the head it stages over and
    /// `addresses`, the catalog of its write, which keys the publication row a hold names.
    pub(crate) fn sections(&self, floor: Timestamp, addresses: &Addresses<'_>) -> Result<MetadataSections> {
        Ok(MetadataSections {
            definitions: (!self.defines.is_empty()).then(|| TableDefinitions { floor, defines: self.defines.clone() }),
            hold: self.hold.as_ref()
                .map(|HoldStep { command, observed_at, floor }| ScopedHoldEdit::resolve(command, *observed_at, *floor, Some(addresses)))
                .transpose()?,
            staging: self.staging.clone(),
            generation_floors: self.generation_floors.clone(),
            fence_edits: self.fence_edits.clone(),
            set_globals: self.set_globals.clone(),
            instant_series: self.instant_series.clone(),
            owner_counter_edit: self.owner_counter_edit.clone(),
            custody_edep: self.custody_edep.clone(),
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
        if self.custody_edep.is_some() {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "Owner metadata requires its transaction entry or owner share"));
        }
        if !self.has_stored_edits() {
            return Ok(None);
        }
        Ok(Some(self.message_fields()?))
    }

    fn message_fields(&self) -> Result<proto::TransactionMetadata> {
        Ok(proto::TransactionMetadata {
            definitions: (!self.defines.is_empty())
                .then(|| owner_section(&TableDefinitions { floor: Timestamp::MIN, defines: self.defines.clone() }))
                .transpose()?,
            hold: self.hold.as_ref().map(HoldStep::message),
            publication_staging_edit: self.staging.as_ref().map(owner_section).transpose()?,
            fence_edits: self.fence_edits.as_ref().map(owner_section).transpose()?,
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
        if let Some(stamp) = &self.custody_edep {
            digest.update(owner_section(stamp)?.encode_to_vec());
        }
        Ok(Some(digest.finalize().into()))
    }

    /// The metadata [`Metadata::message`] carried, refusing a message that changes nothing (a record that changes
    /// nothing carries none) and definitions recorded over a history floor.
    pub(super) fn of_message(message: proto::TransactionMetadata) -> Result<Self> {
        let defines = match message.definitions {
            Some(section) => {
                let TableDefinitions { floor, defines } = owner_section_of(section)?;
                if floor != Timestamp::MIN {
                    return Err(family::invalid("A record's definitions carry no history floor"));
                }
                defines
            }
            None => Vec::new(),
        };
        let metadata = Self {
            defines,
            hold: message.hold.map(HoldStep::of_message).transpose()?,
            staging: message.publication_staging_edit.map(owner_section_of).transpose()?,
            generation_floors: None,
            fence_edits: message.fence_edits.map(owner_section_of).transpose()?,
            set_globals: message.set_globals.map(owner_section_of).transpose()?,
            instant_series: message.instant_series.map(owner_section_of).transpose()?,
            owner_counter_edit: message.owner_counter_edit.map(owner_section_of).transpose()?,
            custody_edep: None,
        };
        if metadata.is_empty() {
            return Err(family::invalid("A record's metadata message changes nothing"));
        }
        Ok(metadata)
    }
}

impl HoldStep {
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
    let framed = Framed::encode(value)?;
    Ok(proto::OwnerSection {
        family: Some(framed.family().to_owned()), schema: Some(framed.schema().0.to_vec()), body: Some(framed.bytes().to_vec()),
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
    generation_floors: Option<GenerationFloors>,
    fence_edits: Option<FenceEdits>,
    set_globals: Option<SetGlobals>,
    instant_series: Option<InstantSeriesDelta>,
    owner_counter_edit: Option<OwnerCounterEdit>,
    custody_edep: Option<CustodyEdep>,
    pub(super) text_erase: Option<TextEraseCorrections>,
    pub(super) text_writes: Option<TextWriteUpdates>,
    /// The payload-free addresses of the row events it wrote (SHARD-v2 R61), authored only by a database of shards.
    pub(super) row_addresses: Option<RowAddresses>,
    pub(super) routed: bool,
}

impl MetadataSections {
    pub(super) fn routed(
        text_erase: Option<TextEraseCorrections>, text_writes: Option<TextWriteUpdates>, row_addresses: Option<RowAddresses>,
    ) -> Self {
        Self { text_erase, text_writes, row_addresses, routed: true, ..Self::default() }
    }

    /// The history floor the definitions were decided over, if the transaction sets any.
    pub(crate) fn floor(&self) -> Option<Timestamp> { self.definitions.as_ref().map(|definitions| definitions.floor) }

    /// The metadata these sections carry. A restore's rewind and a fork child's inheritance are their own entries'
    /// sections, never a transaction's, and are refused.
    fn metadata(&self) -> Result<Metadata> {
        Ok(Metadata {
            defines: self.definitions.iter().flat_map(|definitions| definitions.defines.iter().cloned()).collect(),
            hold: self.hold.as_ref().map(|edit| HoldStep { command: edit.command(), observed_at: edit.observed_at, floor: edit.floor }),
            staging: self.staging.clone(),
            generation_floors: self.generation_floors.clone(),
            fence_edits: self.fence_edits.clone(),
            set_globals: self.set_globals.clone(),
            instant_series: self.instant_series.clone(),
            owner_counter_edit: self.owner_counter_edit.clone(),
            custody_edep: self.custody_edep.clone(),
        })
    }

    fn encode_primary_sections(&self, sections: &mut Vec<Section>) -> Result<()> {
        if let Some(definitions) = &self.definitions { sections.push(Framed::encode(definitions)?); }
        if let Some(hold) = &self.hold { sections.push(Framed::encode(hold)?); }
        if let Some(staging) = &self.staging { sections.push(Framed::encode(staging)?); }
        if let Some(edits) = &self.fence_edits { sections.push(Framed::encode(edits)?); }
        if let Some(delta) = &self.instant_series { sections.push(Framed::encode(delta)?); }
        if let Some(changes) = &self.set_globals { sections.push(Framed::encode(changes)?); }
        Ok(())
    }

    fn encode_aux_sections(&self, sections: &mut Vec<Section>) -> Result<()> {
        if let Some(edit) = &self.owner_counter_edit { sections.push(Framed::encode(edit)?); }
        if let Some(stamp) = &self.custody_edep { sections.push(Framed::encode(stamp)?); }
        if let Some(erase) = &self.text_erase { sections.push(Framed::encode(erase)?); }
        if let Some(writes) = &self.text_writes { sections.push(Framed::encode(writes)?); }
        if let Some(addresses) = &self.row_addresses { sections.push(Framed::encode(addresses)?); }
        Ok(())
    }

    fn encode(&self) -> Result<Vec<Section>> {
        let mut sections = Vec::new();
        self.encode_primary_sections(&mut sections)?;
        self.encode_aux_sections(&mut sections)?;
        Ok(sections)
    }

    fn from_entry(entry: &Entry, derived: &Metadata) -> Result<Self> {
        Ok(Self {
            definitions: entry.decode_section()?,
            hold: entry.decode_section()?,
            staging: entry.decode_section()?,
            generation_floors: derived.generation_floors.clone(),
            fence_edits: entry.decode_section()?,
            set_globals: entry.decode_section()?,
            instant_series: entry.decode_section()?,
            owner_counter_edit: entry.decode_section()?,
            custody_edep: entry.decode_section()?,
            text_erase: entry.decode_section()?,
            text_writes: entry.decode_section()?,
            row_addresses: entry.decode_section()?,
            routed: false,
        })
    }
}

fn writes_edep(effects: &[Effect]) -> bool {
    effects.iter().any(|effect| {
        effect.written_table().is_some() || effect.is_erase()
    })
}


impl ResolvedTransact {
    fn check_erasure_marker_effects(&self) -> Result<()> {
        // Only a selected adapter erase writes local markers. A family resolution
        // authenticates the issuer, position and exact digest list in its own ticket.
        let has_marker = self.effects.iter().any(|effect| matches!(effect,
            Effect::Put { table, .. } if *table == crate::erased_units::marker_table()
        ));
        if !entry_step::marker_put_admitted(self.adapter_frame.is_some(), has_marker) {
            return Err(invalid_record());
        }
        let has_family = self.effects.iter().any(|effect| matches!(effect, Effect::FamilyErase { .. }));
        if !entry_step::family_erase_admitted(has_family, self.is_family_erase_resolution()) {
            return Err(invalid_record());
        }
        Ok(())
    }

    fn check_held_and_owed_effects(&self) -> Result<()> {
        // Copies go ahead of their erase, and leave without it, in the writer's own records alone. The erase that keeps them
        // closes the units, and its replay checks that it names all of them.
        let steps: Vec<_> = self.effects.iter().filter_map(|effect| match effect { Effect::HeldCopies { step, .. } => Some(*step), _ => None }).collect();
        let single_finished = matches!(steps.as_slice(), [HeldCopiesStep::Finished { .. }]);
        let closed_empty = crate::record_effect::closed_by(&self.effects).is_empty();
        if !entry_step::held_copies_steps_admitted(
            steps.len(), single_finished, self.adapter_frame.is_some(), closed_empty, self.is_held_copies_record(),
        ) {
            return Err(invalid_record());
        }
        // Only an adapter batch that closes a unit leaves rows to later records. Its replay checks which of them it names
        // itself ([`rtdb_typed::erase::parts::names_only_changed`]).
        let owed = self.effects.iter().filter(|effect| matches!(effect, Effect::RowsOwed { .. })).count();
        if !entry_step::rows_owed_admitted(owed, self.adapter_frame.is_some(), closed_empty) {
            return Err(invalid_record());
        }
        Ok(())
    }

    /// Checks every owner section the record carries beside its batch against the decision it records.
    pub(super) fn check_owner_sections(&self) -> Result<()> {
        self.check_erasure_marker_effects()?;
        self.check_held_and_owed_effects()?;
        if let Some(delta) = &self.metadata.instant_series {
            delta.require_cut(self.receipt.timed_cut())?;
            if self.adapter_frame.is_none() || matches!(self.receipt.outcome, super::Outcome::Refused { .. }) {
                return Err(invalid_record());
            }
        }
        self.check_write_admission()?;
        if self.receipt.decision.is_some() && self.decision_outcome().is_none() { return Err(invalid_record()); }
        self.check_reaction_retirements()
    }

    /// The commitment this decision's frame header signs, so that a reply can prove the outcome it states
    /// ([`rtdb_typed::submit::decision`]). `None` for a decision that carries no binding, which no caller is answered with
    /// evidence of. A binding on anything but a recorded typed outcome is refused.
    pub(crate) fn decision_commitment(&self) -> Result<Option<[u8; 32]>> {
        stated::stated(
            self.receipt.decision.as_ref(), &self.receipt.key, self.decision_outcome(),
            rtdb_typed::submit::decision::commitment,
        ).map_err(|stated::Uncommitted| invalid_record())
    }

    /// The recorded typed outcome, `None` for any other transaction.
    fn decision_outcome(&self) -> Option<rtdb_typed::submit::decision::Outcome<'_>> {
        use rtdb_typed::submit::{Evidence, decision::{Outcome, RefusalClass}};

        match &self.receipt.adapter {
            Some(evidence @ Evidence::Applied { .. }) => Some(Outcome::Applied {
                evidence, admission: self.receipt.admission.as_ref().map(EventAdmission::encoded),
            }),
            Some(Evidence::Refused(cause)) => RefusalClass::of(cause).map(Outcome::Refused),
            None if self.receipt.sources_retired() => Some(Outcome::Refused(RefusalClass::SourcesRetired)),
            Some(Evidence::Validated { .. } | Evidence::Unrecorded(_)) | None => None,
        }
    }

    /// A reaction retirement rides only in the frameless refused entry of the firing the gate refused: no frame, no
    /// metadata, no effect and the recorded `ReactionSourcesRetired` refusal.
    fn check_reaction_retirements(&self) -> Result<()> {
        if self.reaction_retirements.is_none() {
            return Ok(());
        }
        let retired = matches!(&self.receipt.outcome, super::Outcome::Refused { error }
            if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired)));
        if !retired || self.adapter_frame.is_some() || !self.effects.is_empty() || !self.metadata.is_empty() {
            return Err(invalid_record());
        }
        Ok(())
    }

    /// Fresh recording and reopening select the same non-refused application events.
    pub(super) fn carries_application_events(&self) -> bool {
        !matches!(self.receipt.outcome, super::Outcome::Refused { .. })
            && (!self.metadata.instant_edits().is_empty()
                || self.effects.iter().any(|effect| super::db_writer::application_event_table(effect).is_some()))
    }

    /// The owner section and the receipt carry one admission: the receipt row is written from the receipt, so a leader
    /// staging its decision and a follower replaying the entry write the same row.
    fn check_write_admission(&self) -> Result<()> {
        if self.receipt.admission != self.write_admission { return Err(invalid_record()); }
        if !self.carries_application_events() {
            return if self.write_admission.is_none() { Ok(()) } else { Err(invalid_record()) };
        }
        let expected = self.request.as_ref().map(super::RecordedRequest::client_admission_digest).transpose()?.flatten();
        let actual = self.write_admission.as_ref().map(|section| {
            let admission = rtdb_wire::admission::decode_write_admission(section.encoded())?;
            admission.client_tag.as_ref().map(rtdb_value::admission::ClientAdmissionTag::try_from).transpose()
        }).transpose()?.flatten();
        if actual.as_ref().map(rtdb_value::admission::ClientAdmissionTag::commitment) != expected {
            return Err(invalid_record());
        }
        Ok(())
    }

    pub fn custody_edep(&self) -> Option<u64> {
        self.metadata.custody_edep.map(|section| section.0)
    }

    pub(super) fn check_custody_edep_binding(&self) -> Result<()> {
        let admitted = self.request.as_ref().map(super::RecordedRequest::custody_edep).transpose()?.flatten();
        let expected = admitted.filter(|_| (writes_edep(&self.effects) || !self.metadata.instant_edits().is_empty()) && !matches!(self.receipt.outcome, super::Outcome::Refused { .. }));
        if self.custody_edep() != expected {
            return Err(invalid_record());
        }
        Ok(())
    }

    pub(super) fn check_custody_edep(&self) -> Result<()> {
        let own_order = [crate::request::resolution_namespace(), crate::request::held_copies_namespace()].map(Some).contains(&self.receipt_namespace);
        let valid = entry_step::custody_edep_valid(
            self.custody_edep().is_some(),
            writes_edep(&self.effects),
            self.metadata.instant_edits().is_empty(),
            matches!(self.receipt.outcome, super::Outcome::Refused { .. }),
            self.adapter_frame.is_some(),
            own_order,
        );
        if !valid {
            return Err(invalid_record());
        }
        Ok(())
    }



}

impl ResolvedTransact {
    pub fn staging_settlement(&self) -> Option<&StagingRootEdit> { self.metadata.staging() }

    /// The only staging edit allowed by a non-Publish closing decision.
    pub(crate) fn has_erasure_staging_release(&self) -> bool {
        self.staging_settlement().is_some_and(|edit| {
            edit.decision_time().is_none()
                && edit.next.charged_bytes() < edit.predecessor.charged_bytes()
                && edit.next.release_ledger().is_some()
                && edit.next.release_ledger() != edit.predecessor.release_ledger()
                && !crate::record_effect::closed_by(&self.effects).is_empty()
        })
    }

    /// Finalizes the staged root after the selected effects have named the units they close.
    /// Returns the metadata sections of the settled record, which [`Self::settled_entry`] encodes.
    pub(crate) fn settle_erased_staging(&mut self, entry: &Entry, edit: StagingRootEdit) -> Result<MetadataSections> {
        if entry.section(GenerationFloorSection::NAME).is_some() { return Err(invalid_record()); }
        let mut metadata = MetadataSections::from_entry(entry, &self.metadata)?;
        metadata.staging = Some(edit.clone());
        self.metadata.settle_staging(edit);
        if let Some(bytes) = &mut self.adapter_frame {
            let mut frame = crate::adapter::SubmitFrame::decode(bytes)?;
            frame.set_metadata_digest(self.metadata.submit_digest()?);
            *bytes = frame.encode()?;
            self.opened.reframe();
            self.receipt.adapter = Some(frame.evidence(rtdb_typed::submit::batch_digest(bytes)));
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
    pub(crate) fn carried_payload(&self) -> Result<rtdb_format::log_record::TransactionPayload> {
        let Self::Tx(tx) = self;
        tx.check_owner_sections()?;
        let mut sections = Vec::new();
        let mut record = tx.clone();
        if let Some(stamp) = record.metadata.custody_edep.take() {
            sections.push(Framed::encode(&stamp)?);
        }
        if let Some(admission) = record.write_admission.take() {
            sections.push(Framed::encode(&admission)?);
        }
        if let Some(binding) = record.receipt.decision.take() {
            sections.push(Framed::encode(&DecisionBinding(binding.to_bytes()))?);
        }
        if let Some(retirements) = record.reaction_retirements.take() {
            sections.push(Framed::encode(&retirements)?);
        }
        let payload = Self::Tx(record).encode()?;
        Ok(rtdb_format::log_record::TransactionPayload { payload: payload.to_vec(), sections })
    }

    /// The transaction of a record that carries its message, and beside it the owner sections that the message leaves out.
    pub fn from_carried(carried: rtdb_format::log_record::TransactionPayloadRef<'_>) -> Result<Self> {
        let Self::Tx(mut tx) = Self::decode(carried.payload).map_err(|error| {
            if error.code == rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED {
                return error;
            }
            Anomaly::from_code(crate::errors::CARRIED_INVALID, "A carried payload must be one resolved transaction")
        })?;
        let entry = Entry::new(carried.sections.to_vec())?;
        tx.metadata.custody_edep = entry.decode_section::<CustodyEdep>()?;
        tx.write_admission = entry.decode_section::<EventAdmission>()?;
        tx.receipt.admission = tx.write_admission.clone();
        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_typed::submit::decision::Binding::from_bytes(&binding.0));
        tx.reaction_retirements = entry.decode_section::<ReactionRetirements>()?;
        if let Some(section) = carried.sections.iter().find(|section| {
            !SectionFamily::of(section.family()).is_some_and(SectionFamily::stands_beside_payload)
        }) {
            return Err(Anomaly::from_code(rtdb_value::errors::BEHIND_SCHEMA,
                format!("Unknown section {} beside a carried transaction", section.family())));
        }
        tx.check_custody_edep()?;
        tx.check_custody_edep_binding()?;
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

pub(crate) fn encode_tx_entry(tx: &ResolvedTransact, sections: &MetadataSections) -> Result<Entry> {
    tx.check_owner_sections()?;
    if sections.metadata()? != tx.metadata {
        return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections must carry its record's metadata"));
    }
    let mut entry = sections.encode()?;
    if let Some(admission) = &tx.write_admission {
        entry.push(Framed::encode(admission)?);
    }
    if let Some(binding) = tx.receipt.decision {
        entry.push(Framed::encode(&DecisionBinding(binding.to_bytes()))?);
    }
    if let Some(retirements) = &tx.reaction_retirements {
        entry.push(Framed::encode(retirements)?);
    }
    let batch = TxBatch { payload: super::outcome::encode_for_entry(tx)?, objects: Vec::new() };
    entry.push(Framed::encode(&batch)?);
    let entry = Entry::new(entry)?;
    // An opening takes the metadata from these sections. A plain batch carries none, and each lookup finds nothing.
    let mut read = MetadataSections::from_entry(&entry, &tx.metadata)?;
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
            entry.section(CustodyEdep::NAME).is_some(),
            entry.section(rtdb_history::lineage::Restored::NAME).is_some(),
            entry.section(EdepHeadRestore::NAME).is_some(),
            entry.section(InstantSeriesDelta::NAME).is_some(),
            entry.section(OwnerCounterEdit::NAME).is_some(),
            entry.section(EventAdmission::NAME).is_some(),
            entry.section(DecisionBinding::NAME).is_some(),
            entry.section(ReactionRetirements::NAME).is_some(),
        );
        if orphan {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An owner qualifier section requires its transaction batch"));
        }
        Ok(())
    }

    fn open_application_batch(entry: &Entry, batch: &TxBatch) -> Result<ResolvedTransact> {
        let TransactionRecord::Tx(mut tx) = TransactionRecord::decode(&batch.payload)?;
        if tx.metadata.has_stored_edits() {
            return Err(invalid_record());
        }
        let sections = MetadataSections::from_entry(entry, &tx.metadata)?;
        tx.metadata = sections.metadata()?;
        if let Some(frame) = tx.submit_frame()? {
            frame.check_metadata_digest(tx.metadata.submit_digest()?)?;
        }
        tx.write_admission = entry.decode_section::<EventAdmission>()?;
        tx.receipt.admission = tx.write_admission.clone();
        tx.receipt.decision = entry.decode_section::<DecisionBinding>()?.map(|binding| rtdb_typed::submit::decision::Binding::from_bytes(&binding.0));
        tx.reaction_retirements = entry.decode_section::<ReactionRetirements>()?;
        tx.check_owner_sections()?;
        tx.check_custody_edep()?;
        tx.check_custody_edep_binding()?;
        tx.appended = Some(sections);
        Ok(tx)
    }

    pub(crate) fn read_with_trust_admission(
        entry: &Entry, admit_trust: impl FnOnce() -> Result<()>,
    ) -> Result<Option<Self>> {
        match entry_step::entry_section_gate(
            entry.section(GenerationFloorSection::NAME).is_some(),
            entry.section("rtdb.fold.AnchorAttempts").is_some(),
        ) {
            entry_step::EntrySectionGate::InvalidRecord => return Err(invalid_record()),
            entry_step::EntrySectionGate::ExtensionUnsupported => return Err(rtdb_format::log_record::extension_unsupported()),
            entry_step::EntrySectionGate::Ok => {}
        }
        let Some(batch) = entry.decode_section::<TxBatch>()? else {
            Self::check_no_orphan_qualifiers(entry)?;
            return Ok(None);
        };
        if entry.section(rtdb_history::lineage::Restored::NAME).is_some() {
            return Err(invalid_record());
        }
        if has_trust_authority(&batch) {
            admit_trust()?;
            return Ok(Some(Self::Trust(open_trust_batch(entry, &batch)?)));
        }
        Ok(Some(Self::Application(Self::open_application_batch(entry, &batch)?)))
    }
}

/// A trust-only batch has no request, receipt, application effects or referenced objects.
pub fn trust_only_entry(edit: &TrustRevocations) -> Result<Entry> {
    let payload = proto::TransactionRecord {
        authority: Some(proto::TransactionAuthority {
            trust_revocations: Some(super::outcome::trust_message(edit)),
        }),
        ..Default::default()
    }.encode_to_vec();
    Entry::single(&TxBatch { payload, objects: Vec::new() })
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
    // All application transactions begin with an admitted fingerprint (field 1).
    // Only the trust-only carrier starts with its sole field, TransactionAuthority (field 12).
    entry_step::is_trust_authority_tag(batch.payload.first().copied())
}

fn open_trust_batch(entry: &Entry, batch: &TxBatch) -> Result<TrustRevocations> {
    let wire: proto::TransactionRecord = family::decode(&batch.payload)?;
    let rows = wire.authority.and_then(|authority| authority.trust_revocations).ok_or_else(invalid_record)?;
    let edit = super::outcome::trust_of(rows)?;
    if &trust_only_entry(&edit)? != entry { return Err(invalid_record()); }
    Ok(edit)
}
