//! Retained place pages and publication evidence over a captured typed table.

use rtdb_fold_persisted::{index::occupancy_sections_at, snapshot::Snapshot};
use rtdb_index::{occupancy, read_token::{DerivedReadToken, TokenPayload}, witness::{DerivedFootprint, WitnessEvidence}};
use rtdb_typed::{filter::{ValidSelect, WitnessSelection}, model::{MAX_KEY_BYTES, TableName}};
use rtdb_value::{
    coord::{Cut, TimedCut}, error::{Anomaly, IncorrectKind, Kind, Result, UnsupportedKind},
    id::TableRef, labels::{ReaderScope, RowAccess}, timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use std::num::NonZeroUsize;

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
fn retained_context(
    head: &CapturedHead, snapshot: &Snapshot, table: &TableRef, scope: &ReaderScope, erasure: [u8; 32],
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
    for trie in snapshot.trie_entries(table) {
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
    stamp.finalize().into()
}

pub(crate) async fn page(
    head: &CapturedHead, storage: &DatabaseFiles, tokens: &ReadTokens, scope: &ReaderScope,
    table: TableName, cut: TimedCut, resume: Option<Cursor>, limit: NonZeroUsize,
) -> Result<Page> {
    if !head.shard_placement().is_absent() {
        return Err(Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(),
            "A placed database needs complete cell-owner occupancy and publication evidence"));
    }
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
    let open = rtdb_fold_persisted::read::open(head.fold(), cut, std::slice::from_ref(&name)).await?;
    let erasure = head.erasure_fingerprint();
    let context = retained_context(head, open.snapshot(), &name, scope, erasure);
    if resume.as_ref().is_some_and(|cursor| cursor.cut != cut || cursor.context != context) {
        return Err(Cursor::invalid());
    }
    let range = occupancy::after(resume.as_ref().map(|cursor| cursor.after.as_slice()));
    let sections = occupancy_sections_at(open.snapshot(), storage.engine_files(), &name, &range,
        cut.basis.position(), storage.engine_files().read_memory()).await?;
    let read = sections.read();
    let mut extents = occupancy::extents(&read, &range, definition.generation);
    let places = extents.by_ref().take(limit.get()).map(|extent| extent.map(|extent| extent.place)).collect::<Result<Vec<_>>>()?;
    let next = if extents.next().transpose()?.is_some() {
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
