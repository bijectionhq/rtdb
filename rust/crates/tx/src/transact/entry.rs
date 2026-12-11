//! A transaction's metadata and its history entry (Pass B §3.4).
//!
//! A transaction's [`Metadata`] is what it changes beyond its rows: the definitions it sets, the scoped hold it takes or
//! releases, and its source step. A record carries it beside its effects, never among them, and the head folds it ahead
//! of the record's rows, in that order.
//!
//! Its entry carries the metadata as its owners' sections, then the rest of its record as its [`TxBatch`]. The leader
//! builds the sections from the staged write that resolved them ([`Metadata::sections`]), so a hold names its
//! publication row by the oid and iid that write keyed it at. Every reader of an entry takes the metadata back from the
//! sections ([`TransactionRecord::from_entry`]); a replay stages the record again and refuses an entry whose sections
//! differ from the ones its staging builds.

use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_fold_persisted::{
    history::{Addresses, DbHead, FenceEdits, GenerationFloorSection, ScopedHoldEdit, SetGlobals, StagingRootEdit, TableDefinitions},
    scoped_hold::{HoldRequest, PublicationRow, ScopedHoldCommand},
    sections::{RowAddresses, TextEraseCorrections, TextWriteUpdates, TxBatch},
};
use rtdb_history::{Entry, Section};
use rtdb_source_state::register::SourceSection;
use rtdb_typed::generation_floor::GenerationFloors;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};

use super::{BranchTable, ResolvedTransact, TransactionRecord, invalid_record};
use crate::family::{self, array, cut, cut_of, entity_id, entity_id_of, proto, required, table_of, table_ref, timestamp_of};

/// What one transaction changes beyond its rows (Pass B §3.4): the definitions it sets, in its own order, then the
/// scoped hold it takes or releases, then its source step. The head folds it ahead of the transaction's rows, so a
/// definition takes effect at the transaction's start.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metadata {
    defines: Vec<(TableRef, BranchTable)>,
    hold: Option<HoldStep>,
    source: Option<SourceSection>,
    staging: Option<StagingRootEdit>,
    generation_floors: Option<GenerationFloorSection>,
    fence_edits: Option<FenceEdits>,
    set_globals: Option<SetGlobals>,
}

/// The scoped hold a transaction takes or releases: `floor` is the history floor when it was decided, which bounds
/// from below the system time its basis reads.
#[derive(Clone, Debug, PartialEq)]
struct HoldStep {
    command: ScopedHoldCommand,
    observed_at: Timestamp,
    floor: Timestamp,
}

impl Metadata {
    /// The definitions it sets, in the order it set them.
    pub fn defines(&self) -> &[(TableRef, BranchTable)] { &self.defines }

    /// Its source step, if it takes one.
    pub fn source(&self) -> Option<&SourceSection> { self.source.as_ref() }

    pub fn is_empty(&self) -> bool { self.is_empty_except_generation_floors() && self.generation_floors.is_none() }

    pub(crate) fn is_empty_except_generation_floors(&self) -> bool {
        self.defines.is_empty() && self.hold.is_none() && self.source.is_none() && self.staging.is_none() && self.fence_edits.is_none() && self.set_globals.is_none()
    }

    pub fn generation_floors(&self) -> Option<&GenerationFloors> {
        self.generation_floors.as_ref().map(|section| &section.0)
    }

    pub(super) fn set_generation_floors(&mut self, floors: GenerationFloors) {
        self.generation_floors = (!floors.is_empty()).then_some(GenerationFloorSection(floors));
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

    pub(super) fn defines_only(&self) -> bool {
        !self.defines.is_empty() && self.hold.is_none() && self.source.is_none() && self.staging.is_none()
            && self.generation_floors.is_none() && self.fence_edits.is_none() && self.set_globals.is_none()
    }

    pub(super) fn staging(&self) -> Option<&StagingRootEdit> { self.staging.as_ref() }

    pub(super) fn settle_staging(&mut self, edit: StagingRootEdit) { self.staging = Some(edit); }

    /// Sets the staging-root edit one owner's share of a publication settles, or none (SHARD-v2 R37, R57 §7).
    pub(super) fn set_staging(&mut self, edit: Option<StagingRootEdit>) { self.staging = edit; }

    /// The table of the row its hold names, which folding the hold keys into an oid and an iid.
    pub(crate) fn addressed_table(&self) -> Option<&TableRef> {
        match &self.hold.as_ref()?.command {
            ScopedHoldCommand::Retain(hold) => Some(&hold.publication.table),
            ScopedHoldCommand::Release { .. } => None,
        }
    }

    /// Whether a shard other than home folds any of it as home's global record (SHARD-v1 V6): a definition, a released
    /// hold or a source step, none of which names a row.
    pub fn folds_globally(&self) -> bool {
        !self.defines.is_empty() || self.source.is_some() || self.generation_floors.is_some() || self.fence_edits.is_some()
            || self.set_globals.is_some()
            || self.hold.as_ref().is_some_and(|hold| matches!(hold.command, ScopedHoldCommand::Release { .. }))
    }

    /// Sets `definition` of `table`, after the definitions it already sets.
    pub(crate) fn define(&mut self, table: TableRef, definition: BranchTable) {
        self.defines.push((table, definition));
    }

    /// Takes the source step `step`; a transaction takes at most one.
    pub(crate) fn step_source(&mut self, step: SourceSection) -> Result<()> {
        if self.source.replace(step).is_some() {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "A transaction takes at most one source step"));
        }
        Ok(())
    }

    /// Folds it into `head` at the head's cut: its definitions above the history floor `floor`, then its hold, keyed
    /// over `addresses`, the catalog of the write that carries it, then its source step.
    pub(crate) fn fold(&self, head: &DbHead, floor: Timestamp, addresses: &Addresses<'_>) -> Result<DbHead> {
        let mut head = self.defines.iter()
            .try_fold(head.clone(), |head, (table, definition)| head.define(table.clone(), definition.clone(), floor))?;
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
        if let Some(changes) = &self.set_globals {
            head = head.with_set_globals(changes)?;
        }
        match &self.source {
            Some(step) => head.source_step(step),
            None => Ok(head),
        }
    }

    /// Folds what of it names no row into `head` as a shard other than home folds home's global record (SHARD-v1 V6),
    /// stamped at home's cut, the record's `version` and the `time` it took ([`DbHead::apply_global`]): its definitions
    /// with no history floor, a released hold and its source step. A retained hold names a row, which the shard that
    /// holds the row folds with the record's rows.
    pub fn fold_global(&self, head: &DbHead, version: u64, time: Timestamp) -> Result<DbHead> {
        head.apply_global(version, time, |stamped| {
            let mut head = self.defines.iter()
                .try_fold(stamped.clone(), |head, (table, definition)| head.define(table.clone(), definition.clone(), Timestamp::MIN))?;
            if let Some(HoldStep { command: command @ ScopedHoldCommand::Release { .. }, observed_at, floor }) = &self.hold {
                head = head.hold(command.clone(), *observed_at, *floor, None)?;
            }
            if let Some(raised) = self.generation_floors() {
                head = head.with_generation_floors(raised);
            }
            if let Some(edits) = self.fence_edits() {
                let folded = edits.fold(head.fence_floors(), head.head().basis.version())?;
                head = head.with_fence_floors(folded.register);
            }
            if let Some(changes) = &self.set_globals {
                head = head.with_set_globals(changes)?;
            }
            match &self.source {
                Some(step) => head.source_step(step),
                None => Ok(head),
            }
        })
    }

    /// Its owners' sections as staging builds them, over the history floor `floor` of the head it stages over and
    /// `addresses`, the catalog of its write, which keys the publication row a hold names.
    pub(crate) fn sections(&self, floor: Timestamp, addresses: &Addresses<'_>) -> Result<MetadataSections> {
        Ok(MetadataSections {
            definitions: (!self.defines.is_empty()).then(|| TableDefinitions { floor, defines: self.defines.clone() }),
            hold: self.hold.as_ref()
                .map(|HoldStep { command, observed_at, floor }| ScopedHoldEdit::resolve(command, *observed_at, *floor, Some(addresses)))
                .transpose()?,
            source: self.source.clone(),
            staging: self.staging.clone(),
            generation_floors: self.generation_floors.clone(),
            fence_edits: self.fence_edits.clone(),
            set_globals: self.set_globals.clone(),
            text_erase: None,
            text_writes: None,
            row_addresses: None,
            routed: false,
        })
    }
}

impl Metadata {
    /// Its message in the tx outcome family, for a record that travels without its entry (a cross-shard share), or
    /// `None` when it changes nothing. Its definitions and source step are their owners' sections; a record does not
    /// carry the history floor its definitions were decided over, so their section records the least timestamp.
    pub(super) fn message(&self) -> Result<Option<proto::TransactionMetadata>> {
        if self.is_empty() {
            return Ok(None);
        }
        Ok(Some(proto::TransactionMetadata {
            definitions: (!self.defines.is_empty())
                .then(|| owner_section(&TableDefinitions { floor: Timestamp::MIN, defines: self.defines.clone() }))
                .transpose()?,
            hold: self.hold.as_ref().map(HoldStep::message),
            source: self.source.as_ref().map(owner_section).transpose()?,
            publication_staging_edit: self.staging.as_ref().map(owner_section).transpose()?,
            generation_floors: self.generation_floors.as_ref().map(owner_section).transpose()?,
            fence_edits: self.fence_edits.as_ref().map(owner_section).transpose()?,
            set_globals: self.set_globals.as_ref().map(owner_section).transpose()?,
        }))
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
            source: message.source.map(owner_section_of).transpose()?,
            staging: message.publication_staging_edit.map(owner_section_of).transpose()?,
            generation_floors: message.generation_floors.map(owner_section_of).transpose()?,
            fence_edits: message.fence_edits.map(owner_section_of).transpose()?,
            set_globals: message.set_globals.map(owner_section_of).transpose()?,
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
            ScopedHoldCommand::Retain(hold) => proto::hold_step::Command::Retain(proto::HoldRetain {
                id: Some(hold.id.to_vec()), owner: Some(hold.owner.to_vec()), basis: Some(cut(hold.basis)),
                valid_at: Some(hold.valid_at.0), expires_at: Some(hold.expires_at.0),
                table: Some(table_ref(&hold.publication.table)), row: Some(entity_id(&hold.publication.id)),
                publication_written: Some(cut(hold.publication_written)),
            }),
            ScopedHoldCommand::Release { id, owner } => proto::hold_step::Command::Release(proto::HoldRelease {
                id: Some(id.to_vec()), owner: Some(owner.to_vec()),
            }),
        };
        proto::HoldStep { observed_at: Some(self.observed_at.0), floor: Some(self.floor.0), command: Some(command) }
    }

    fn of_message(step: proto::HoldStep) -> Result<Self> {
        let command = match required(step.command, "a scoped hold's command")? {
            proto::hold_step::Command::Retain(hold) => ScopedHoldCommand::Retain(HoldRequest {
                id: array(required(hold.id, "a hold's id")?, "hold id")?,
                owner: array(required(hold.owner, "a hold's owner")?, "hold owner")?,
                basis: cut_of(hold.basis)?,
                valid_at: timestamp_of(hold.valid_at, "a hold's valid time")?,
                expires_at: timestamp_of(hold.expires_at, "a hold's expiry")?,
                publication: PublicationRow { table: table_of(hold.table)?, id: entity_id_of(hold.row)? },
                publication_written: cut_of(hold.publication_written)?,
            }),
            proto::hold_step::Command::Release(release) => ScopedHoldCommand::Release {
                id: array(required(release.id, "a released hold's id")?, "hold id")?,
                owner: array(required(release.owner, "a released hold's owner")?, "hold owner")?,
            },
        };
        Ok(Self {
            command,
            observed_at: timestamp_of(step.observed_at, "a hold's observation time")?,
            floor: timestamp_of(step.floor, "a hold's history floor")?,
        })
    }
}

/// `value` as its owner frames it: its family, its schema identity and its bytes.
pub(super) fn owner_section<S: Schema>(value: &S) -> Result<proto::OwnerSection> {
    let framed = Framed::encode(value)?.into_untyped();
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
    source: Option<SourceSection>,
    staging: Option<StagingRootEdit>,
    generation_floors: Option<GenerationFloorSection>,
    fence_edits: Option<FenceEdits>,
    set_globals: Option<SetGlobals>,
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

    /// The sections an owner's share carries beside its record, routed: the owner's text-erase corrections (SHARD-v2 R51) and its
    /// row addresses with the writer receipts the coordinator signed (SHARD-v2 R61). `None` where it carries neither.
    pub(super) fn of_owner_share(text_erase: Option<proto::OwnerSection>, row_addresses: Option<proto::OwnerSection>) -> Result<Option<Self>> {
        let text_erase = text_erase.map(owner_section_of).transpose()?;
        let row_addresses = row_addresses.map(owner_section_of).transpose()?;
        Ok((text_erase.is_some() || row_addresses.is_some()).then(|| Self::routed(text_erase, None, row_addresses)))
    }

    /// The history floor the definitions were decided over, if the transaction sets any.
    pub(crate) fn floor(&self) -> Option<Timestamp> { self.definitions.as_ref().map(|definitions| definitions.floor) }

    /// The metadata these sections carry. A restore's rewind and a fork child's inheritance are their own entries'
    /// sections, never a transaction's, and are refused.
    fn metadata(&self) -> Result<Metadata> {
        if matches!(self.source, Some(SourceSection::Rewind | SourceSection::ForkInherit)) {
            return Err(invalid_record());
        }
        Ok(Metadata {
            defines: self.definitions.iter().flat_map(|definitions| definitions.defines.iter().cloned()).collect(),
            hold: self.hold.as_ref().map(|edit| HoldStep { command: edit.command(), observed_at: edit.observed_at, floor: edit.floor }),
            source: self.source.clone(),
            staging: self.staging.clone(),
            generation_floors: self.generation_floors.clone(),
            fence_edits: self.fence_edits.clone(),
            set_globals: self.set_globals.clone(),
        })
    }

    fn encode(&self) -> Result<Vec<Section>> {
        let mut sections = Vec::new();
        if let Some(definitions) = &self.definitions { sections.push(Framed::encode(definitions)?.into_untyped()); }
        if let Some(hold) = &self.hold { sections.push(Framed::encode(hold)?.into_untyped()); }
        if let Some(source) = &self.source { sections.push(Framed::encode(source)?.into_untyped()); }
        if let Some(staging) = &self.staging { sections.push(Framed::encode(staging)?.into_untyped()); }
        if let Some(raised) = &self.generation_floors { sections.push(Framed::encode(raised)?.into_untyped()); }
        if let Some(edits) = &self.fence_edits { sections.push(Framed::encode(edits)?.into_untyped()); }
        if let Some(changes) = &self.set_globals { sections.push(Framed::encode(changes)?.into_untyped()); }
        if let Some(erase) = &self.text_erase { sections.push(Framed::encode(erase)?.into_untyped()); }
        if let Some(writes) = &self.text_writes { sections.push(Framed::encode(writes)?.into_untyped()); }
        if let Some(addresses) = &self.row_addresses { sections.push(Framed::encode(addresses)?.into_untyped()); }
        Ok(sections)
    }

    fn from_entry(entry: &Entry) -> Result<Self> {
        Ok(Self {
            definitions: entry.decode_section()?,
            hold: entry.decode_section()?,
            source: entry.decode_section()?,
            staging: entry.decode_section()?,
            generation_floors: entry.decode_section()?,
            fence_edits: entry.decode_section()?,
            set_globals: entry.decode_section()?,
            text_erase: entry.decode_section()?,
            text_writes: entry.decode_section()?,
            row_addresses: entry.decode_section()?,
            routed: false,
        })
    }
}

impl TransactionRecord {
    /// The entry this record appends, `sections` the owner sections the staged write that resolved it built of its
    /// metadata: those sections, then the record without its metadata as its batch. The sections must carry exactly the
    /// record's metadata.
    pub fn entry(&self, sections: &MetadataSections) -> Result<Entry> {
        let Self::Tx(tx) = self;
        if sections.metadata()? != tx.metadata {
            return Err(Anomaly::from_code(crate::errors::ENTRY_METADATA, "An entry's metadata sections must carry its record's metadata"));
        }
        let batch = ResolvedTransact { metadata: Metadata::default(), appended: None, ..tx.clone() };
        let mut entry = sections.encode()?;
        let schema = if tx.metadata.sets_globals() {
            TxBatch::ID
        } else if tx.effects().iter().any(|effect| matches!(effect, super::Effect::Anchor { .. })) {
            TxBatch::R97_ID
        } else {
            TxBatch::BASE_ID
        };
        let batch = TxBatch { payload: Self::Tx(batch).encode()?.to_vec(), objects: Vec::new() };
        entry.push(Framed::from_parts(TxBatch::NAME.into(), schema, batch.encode()?));
        Entry::new(entry)
    }

    /// The record `entry` appends, if it holds a transaction: its batch's record with the metadata its sections carry,
    /// remembering those sections for the replay that stages it to check. A batch that carries metadata of its own is
    /// refused: an entry carries it only as sections.
    pub fn from_entry(entry: &Entry) -> Result<Option<Self>> {
        let Some(batch) = entry.decode_section::<TxBatch>()? else { return Ok(None) };
        let Self::Tx(mut tx) = Self::decode(&batch.payload)?;
        if !tx.metadata.is_empty() {
            return Err(invalid_record());
        }
        let sections = MetadataSections::from_entry(entry)?;
        tx.metadata = sections.metadata()?;
        tx.appended = Some(sections);
        Ok(Some(Self::Tx(tx)))
    }
}
