//! A transaction's history entry (Pass B §3.4): its metadata effects as their owners' sections, which the head folds
//! ahead of its rows (the definitions it sets, then the scoped hold it takes or releases, then its source step), and
//! the rest of its record as its [`TxBatch`].
//!
//! The leader builds the metadata sections from the staged write that resolved them ([`Metadata::observe`]), so a
//! hold names its publication row by the oid and iid that write keyed it at. Every reader of an entry splices them
//! back ahead of the batch's effects ([`TransactionRecord::from_entry`]); a replay stages the spliced record again
//! and refuses an entry whose sections differ from the ones its staging builds.

use rtdb_format::schema::Framed;
use rtdb_fold_persisted::{
    history::{Addresses, ScopedHoldEdit, TableDefinitions},
    sections::TxBatch,
};
use rtdb_history::{Entry, Section};
use rtdb_source_state::register::SourceSection;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::{Effect, FoldMetaEffect, ResolvedTransact, TransactionRecord, invalid_record};

/// The owner sections of one record's metadata effects, in the order the head folds them.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Metadata {
    definitions: Option<TableDefinitions>,
    hold: Option<ScopedHoldEdit>,
    source: Option<SourceSection>,
}

impl Metadata {
    /// Adds the section of one metadata effect as staging applies it, over the history floor `floor` of the head it
    /// stages over and `addresses`, the catalog of its write. A record's metadata effects lead its effects, the
    /// definitions first, then at most one scoped hold, then at most one source step; any other order, and any effect
    /// a control record carries rather than a transaction, is refused.
    pub(crate) fn observe(&mut self, effect: &FoldMetaEffect, floor: Timestamp, addresses: &Addresses<'_>) -> Result<()> {
        match effect {
            FoldMetaEffect::Define { table, definition } => {
                if self.hold.is_some() || self.source.is_some() {
                    return Err(out_of_order());
                }
                self.definitions.get_or_insert_with(|| TableDefinitions { floor, defines: Vec::new() })
                    .defines.push((table.clone(), definition.clone()));
            }
            FoldMetaEffect::ScopedHold { command, observed_at, floor } => {
                if self.hold.is_some() || self.source.is_some() {
                    return Err(out_of_order());
                }
                self.hold = Some(ScopedHoldEdit::resolve(command, *observed_at, *floor, Some(addresses))?);
            }
            source => {
                if self.source.is_some() {
                    return Err(out_of_order());
                }
                self.source = Some(source_section(source)?);
            }
        }
        Ok(())
    }

    /// The history floor the definitions were decided over, if the record sets any.
    pub(crate) fn floor(&self) -> Option<Timestamp> { self.definitions.as_ref().map(|definitions| definitions.floor) }

    /// The metadata effects these sections carry, in the order a record holds them, for the database `own`.
    fn effects(&self, own: [u8; 16]) -> Result<Vec<Effect>> {
        let definitions = self.definitions.iter().flat_map(|definitions| &definitions.defines)
            .map(|(table, definition)| FoldMetaEffect::Define { table: table.clone(), definition: definition.clone() });
        let hold = self.hold.iter().map(|edit| FoldMetaEffect::ScopedHold {
            command: edit.command(), observed_at: edit.observed_at, floor: edit.floor,
        });
        let source = self.source.as_ref().map(|section| source_effect(section, own)).transpose()?;
        Ok(definitions.chain(hold).chain(source).map(Effect::Meta).collect())
    }

    fn sections(&self) -> Result<Vec<Section>> {
        let mut sections = Vec::new();
        if let Some(definitions) = &self.definitions { sections.push(Framed::encode(definitions)?.into_untyped()); }
        if let Some(hold) = &self.hold { sections.push(Framed::encode(hold)?.into_untyped()); }
        if let Some(source) = &self.source { sections.push(Framed::encode(source)?.into_untyped()); }
        Ok(sections)
    }

    fn from_entry(entry: &Entry) -> Result<Self> {
        Ok(Self {
            definitions: entry.decode_section()?,
            hold: entry.decode_section()?,
            source: entry.decode_section()?,
        })
    }
}

impl TransactionRecord {
    /// The entry this record appends, `metadata` the sections the staged write that resolved it built: those sections,
    /// then the record without its metadata effects as its batch. The record's effects must lead with exactly the
    /// effects those sections carry.
    pub fn entry(&self, metadata: &Metadata) -> Result<Entry> {
        let Self::Tx(tx) = self;
        let leading = metadata.effects(tx.receipt.basis.database_id())?;
        let (head, rest) = tx.effects.split_at(leading.len().min(tx.effects.len()));
        if head != leading.as_slice() || rest.iter().any(|effect| matches!(effect, Effect::Meta(_))) {
            return Err(Anomaly::fault("rtdb.tx/entry-metadata", "A record's metadata effects must lead its effects as its sections carry them"));
        }
        let batch = ResolvedTransact { effects: rest.to_vec(), appended: None, ..tx.clone() };
        let mut sections = metadata.sections()?;
        sections.push(Framed::encode(&TxBatch { payload: Self::Tx(batch).encode()?.to_vec(), objects: Vec::new() })?.into_untyped());
        Entry::new(sections)
    }

    /// The record `entry` appends, if it holds a transaction: its batch's record with the metadata sections' effects
    /// spliced back ahead of the batch's own, remembering those sections for the replay that stages it to check.
    pub fn from_entry(entry: &Entry) -> Result<Option<Self>> {
        let Some(batch) = entry.decode_section::<TxBatch>()? else { return Ok(None) };
        let Self::Tx(mut tx) = Self::decode(&batch.payload)?;
        if tx.effects.iter().any(|effect| matches!(effect, Effect::Meta(_))) {
            return Err(invalid_record());
        }
        let metadata = Metadata::from_entry(entry)?;
        let mut effects = metadata.effects(tx.receipt.basis.database_id())?;
        effects.append(&mut tx.effects);
        tx.effects = effects;
        tx.appended = Some(metadata);
        Ok(Some(Self::Tx(tx)))
    }
}

/// The source section of a source step effect. A binding's owner is the database whose log holds it, which its fold
/// checks, so the section carries none.
fn source_section(effect: &FoldMetaEffect) -> Result<SourceSection> {
    Ok(match effect.clone() {
        FoldMetaEffect::BindSource {
            owner: _, kind, settings, credential, decode_env, mapper, refusal_policy, cursor, frontier, upstream, from_start,
        } => SourceSection::Bind { kind, settings, credential, decode_env, mapper, refusal_policy, cursor, frontier, upstream, from_start },
        FoldMetaEffect::AdvanceSource { bound_at, end, frontier_fixed, reinstated } => {
            SourceSection::Advance { bound_at, end, frontier_fixed, reinstated }
        }
        FoldMetaEffect::HaltSource { bound_at, reason } => SourceSection::Halt { bound_at, reason },
        FoldMetaEffect::LeaseReleased { generation } => SourceSection::LeaseReleased { generation },
        FoldMetaEffect::UnbindSource => SourceSection::Unbind,
        _ => return Err(invalid_record()),
    })
}

fn source_effect(section: &SourceSection, own: [u8; 16]) -> Result<FoldMetaEffect> {
    Ok(match section.clone() {
        SourceSection::Bind { kind, settings, credential, decode_env, mapper, refusal_policy, cursor, frontier, upstream, from_start } => {
            FoldMetaEffect::BindSource {
                owner: own, kind, settings, credential, decode_env, mapper, refusal_policy, cursor, frontier, upstream, from_start,
            }
        }
        SourceSection::Advance { bound_at, end, frontier_fixed, reinstated } => {
            FoldMetaEffect::AdvanceSource { bound_at, end, frontier_fixed, reinstated }
        }
        SourceSection::Halt { bound_at, reason } => FoldMetaEffect::HaltSource { bound_at, reason },
        SourceSection::LeaseReleased { generation } => FoldMetaEffect::LeaseReleased { generation },
        SourceSection::Unbind => FoldMetaEffect::UnbindSource,
        // A restore's rewind and a fork child's inheritance are their own entries' sections, never a transaction's.
        SourceSection::Rewind | SourceSection::ForkInherit => return Err(invalid_record()),
    })
}

fn out_of_order() -> Anomaly {
    Anomaly::fault("rtdb.tx/entry-metadata", "A record's definitions lead its scoped hold, which leads its source step")
}

/// The metadata effects of one transaction in the order its entry carries them: its definitions in their own order,
/// then its scoped hold, then its source step, each ahead of every other effect, whose order is kept.
pub(crate) fn metadata_first(effects: &mut [Effect]) {
    effects.sort_by_key(|effect| match effect {
        Effect::Meta(FoldMetaEffect::Define { .. }) => 0,
        Effect::Meta(FoldMetaEffect::ScopedHold { .. }) => 1,
        Effect::Meta(_) => 2,
        _ => 3,
    });
}
