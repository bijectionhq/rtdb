//! Retained place pages and publication evidence over a captured typed table.

use rtdb_fold_persisted::{head::HeadState, index::occupancy_sections_at, snapshot::Snapshot};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{occupancy, read_token::{DerivedReadToken, TokenPayload}, section::IndexRead, witness::{DerivedFootprint, WitnessEvidence}};
use rtdb_shard::ShardReads;
use rtdb_typed::{filter::{ValidSelect, WitnessSelection}, model::{MAX_KEY_BYTES, TableName}};
use rtdb_value::{
    coord::{Cut, TimedCut}, error::{Anomaly, IncorrectKind, Kind, Result},
    id::TableRef, index_key::KeyRange, labels::{ReaderScope, RowAccess}, timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use std::{num::NonZeroUsize, sync::Arc};

use crate::{read_capture::CapturedHead, read_files::DatabaseFiles, read_tokens::ReadTokens};

pub const MAX_PAGE_PLACES: usize = 256;

pub enum Start {
    Head,
    At(u64),
    Resume(Vec<u8>),
}

pub struct Request {
    pub table: TableName,
    pub limit: NonZeroUsize,
    pub start: Start,
}

pub struct Page {
    pub cut: TimedCut,
    pub places: Vec<Vec<u8>>,
    pub next: Next,
}

pub enum Next {
    Continuation(Vec<u8>),
    Witness(Vec<u8>),
}

pub(crate) struct Cursor {
    pub(crate) cut: TimedCut,
    context: [u8; 32],
    after: Vec<u8>,
}

impl Cursor {
    const HEADER_BYTES: usize = Cut::WIDTH + 8 + 32;
    pub(crate) const MAX_BYTES: usize = Self::HEADER_BYTES + MAX_KEY_BYTES;

    pub(crate) fn invalid() -> Anomaly {
        Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(),
            "The place census cursor does not match the retained selection; start a new census")
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::HEADER_BYTES + self.after.len());
        bytes.extend(self.cut.basis.to_bytes());
        bytes.extend(self.cut.system_time.0.to_be_bytes());
        bytes.extend(self.context);
        bytes.extend(&self.after);
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let (basis, rest) = bytes.split_first_chunk::<{ Cut::WIDTH }>().ok_or_else(Self::invalid)?;
        let (time, rest) = rest.split_first_chunk::<8>().ok_or_else(Self::invalid)?;
        let (context, after) = rest.split_first_chunk::<32>().ok_or_else(Self::invalid)?;
        if after.is_empty() || after.len() > MAX_KEY_BYTES { return Err(Self::invalid()); }
        let cut = TimedCut { basis: Cut::from_bytes(basis)?, system_time: Timestamp(i64::from_be_bytes(*time)) };
        Ok(Self { cut, context: *context, after: after.to_vec() })
    }
}

/// The cursor survives newer unflushed writes, whose postings lie above the cut.
/// A changed retained file inventory may remove an unconsumed historical place, so it requires a fresh census.
/// `inventory` commits to the retained files the census reads: home's alone, or at a placed database every owner's, with the cells
/// it held at the cut ([`placed_inventory`]).
fn retained_context(
    head: &CapturedHead, table: &TableRef, scope: &ReaderScope, erasure: [u8; 32], inventory: [u8; 32],
) -> [u8; 32] {
    let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-context/v1\0");
    for name in [&table.schema, &table.table] {
        stamp.update((name.len() as u64).to_be_bytes());
        stamp.update(name.as_bytes());
    }
    stamp.update(head.incarnation_at(head.cut().basis.position()).to_be_bytes());
    stamp.update(head.history_floor().0.to_be_bytes());
    stamp.update(scope.read_fingerprint());
    stamp.update(erasure);
    stamp.update(inventory);
    stamp.finalize().into()
}

/// Commits to `table`'s retained files as `snapshot` lists them, each with its data object and inherited fork cap.
fn stamp_files(stamp: &mut Sha256, snapshot: &Snapshot, table: &TableRef) {
    let tries = snapshot.trie_entries(table);
    stamp.update((tries.len() as u64).to_be_bytes());
    for trie in tries {
        let key = trie.key.to_string();
        stamp.update((key.len() as u64).to_be_bytes());
        stamp.update(key.as_bytes());
        if let Some(data) = trie.data_object() {
            stamp.update([1]);
            stamp.update(data.sha256);
        } else {
            stamp.update([0]);
        }
        if let Some(cap) = trie.fork_cap {
            stamp.update([1]);
            stamp.update(cap.position.to_be_bytes());
            stamp.update(cap.system_time.0.to_be_bytes());
        } else {
            stamp.update([0]);
        }
    }
}

/// The complete cell inventory of a placed census at its pinned cut (R77, SHARD-v2 R57 §4): every owner in shard order, the
/// cells it holds at the cut by the reader's map, and its retained files of the table.
fn placed_inventory(reads: &ShardReads, parts: &[(ShardId, HeadState)], table: &TableRef, at: u64) -> Result<[u8; 32]> {
    let mut stamp = Sha256::new_with_prefix(b"rtdb.read/place-census-owners/v1\0");
    stamp.update((parts.len() as u64).to_be_bytes());
    for (shard, head) in parts {
        stamp.update(shard.0.to_be_bytes());
        let cells = reads.placement.cells_of_at(*shard, at)?;
        stamp.update((cells.len() as u64).to_be_bytes());
        for range in cells {
            stamp.update(range.start.to_be_bytes());
            match range.end {
                Some(end) => {
                    stamp.update([1]);
                    stamp.update(end.to_be_bytes());
                }
                None => stamp.update([0]),
            }
        }
        stamp_files(&mut stamp, head.snapshot(), table);
    }
    Ok(stamp.finalize().into())
}

/// The places of one page within `range`, and whether a place follows them.
fn take_places(read: &IndexRead<'_>, range: &KeyRange, generation: u64, limit: NonZeroUsize) -> Result<(Vec<Vec<u8>>, bool)> {
    let mut extents = occupancy::extents(read, range, generation);
    let places = extents.by_ref().take(limit.get()).map(|extent| extent.map(|extent| extent.place)).collect::<Result<Vec<_>>>()?;
    let more = extents.next().transpose()?.is_some();
    Ok((places, more))
}

/// Reads one page of `table`'s retained places at `cut`. A placed database's page is read by `owners` across every owner of the
/// database under one pinned cut, whose complete cell inventory is certified and whose owners' postings are merged by cell
/// custody ([`rtdb_shard::merged_occupancy`]); its cut's time is the version line's there. `None` where no reader of every
/// owner runs here, which refuses a placed census retryably.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn page(
    head: &CapturedHead, storage: &DatabaseFiles, tokens: &ReadTokens, scope: &ReaderScope,
    table: TableName, cut: TimedCut, resume: Option<Cursor>, limit: NonZeroUsize, owners: Option<&ShardReads>,
) -> Result<Page> {
    let name = table.table_ref();
    let definition = head.fold().meta.definition_at_version(&name, cut.basis.version())
        .filter(|definition| !definition.dropped).ok_or_else(|| rtdb_typed::read::unknown_table(&table))?;
    if scope.for_table(crate::visibility::visibility_at_cut(head, &name, cut.basis).is_some()) != RowAccess::All {
        return Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED,
            "A complete place census needs authority over every row of the table"));
    }
    if head.fold().catalog().retirement(&name).is_some() {
        return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The selected table's retained inventory is retired"));
    }
    let range = occupancy::after(resume.as_ref().map(|cursor| cursor.after.as_slice()));
    let files = storage.engine_files();
    let (cut, erasure, places, more) = if head.shard_placement().is_absent() {
        let open = rtdb_fold_persisted::read::open(head.fold(), cut, std::slice::from_ref(&name)).await?;
        let erasure = head.erasure_fingerprint();
        let mut inventory = Sha256::new_with_prefix(b"rtdb.read/place-census-files/v1\0");
        stamp_files(&mut inventory, open.snapshot(), &name);
        let context = retained_context(head, &name, scope, erasure, inventory.finalize().into());
        require_resume(resume.as_ref(), cut, context)?;
        let sections = occupancy_sections_at(open.snapshot(), files, &name, &range, cut.basis.position(), files.read_memory()).await?;
        let (places, more) = take_places(&sections.read(), &range, definition.generation, limit)?;
        (cut, erasure, places, more.then_some(context))
    } else {
        let reads = owners.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "No reader of every owner runs on this node for the census of a placed database"))?;
        let pinned = reads.census_cut(cut.basis.version()).await?;
        pinned.require_held()?;
        let source = rtdb_shard::SectionSource::new(Arc::clone(files), Arc::clone(files.read_memory()));
        let cut = TimedCut { system_time: pinned.time(&source).await?, ..cut };
        let parts: Vec<(ShardId, HeadState)> = pinned.parts().map(|part| (part.shard(), part.head().clone())).collect();
        let erasure = rtdb_shard::census_erasure(pinned.family(), &parts, pinned.version());
        let inventory = placed_inventory(reads, &parts, &name, pinned.version().0)?;
        let context = retained_context(head, &name, scope, erasure, inventory);
        require_resume(resume.as_ref(), cut, context)?;
        let merged = rtdb_shard::merged_occupancy(&parts, &reads.placement, files, files.read_memory(), &name, &range, pinned.version()).await?;
        let (places, more) = take_places(&merged.read(), &range, definition.generation, limit)?;
        // The lease that held the owners' retention must still hold once every posting was read.
        pinned.require_held()?;
        (cut, erasure, places, more.then_some(context))
    };
    let next = if let Some(context) = more {
        let after = places.last().ok_or_else(Cursor::invalid)?.clone();
        Next::Continuation(tokens.seal_place_census_cursor(&Cursor { cut, context, after }).await?)
    } else {
        let selection = WitnessSelection { table, places: Default::default(), families: Default::default(), valid: ValidSelect::All };
        let footprint = DerivedFootprint::place_census(name, definition.generation, erasure);
        let incarnation = head.incarnation_at(head.cut().basis.position());
        let evidence = WitnessEvidence::new(cut, incarnation, scope, selection, footprint, cut.system_time);
        Next::Witness(tokens.seal_witness(&evidence).await?.ok_or_else(DerivedReadToken::invalid)?)
    };
    Ok(Page { cut, places, next })
}

/// A continuation resumes only at its own cut and over the same retained inventory, erasure state and reader.
fn require_resume(resume: Option<&Cursor>, cut: TimedCut, context: [u8; 32]) -> Result<()> {
    if resume.is_some_and(|cursor| cursor.cut != cut || cursor.context != context) {
        return Err(Cursor::invalid());
    }
    Ok(())
}
