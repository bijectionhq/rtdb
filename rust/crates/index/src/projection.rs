//! A projection: one declared index and the pure function from one row version to its derived entries.

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}};

use rtdb_storage_encoding::index_key::{
    FieldValue, KeyRange, OrderedField, ordered_bytes, ordered_field, ordered_component, prefix_range, retained_field, split_ordered_field,
    split_retained_field,
};
use rtdb_text::Analyzer;
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest as _, Sha256};

use super::answer_rules::{self, Operand, Posting};
use super::field_hash::hash_field;
use super::sum_coverage::decimal_shape;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use super::projection_step::{self, OrderedVariant};
use super::section::{Sign, SignedEntry, Summary};
use super::spatial::SpatialImage;
use serde::{Deserialize, Serialize};

/// The vector routing scheme selected by the index definition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum RouterScheme {
    #[default]
    LearnedPerPartition,
}

pub use rtdb_index_section::version::VersionId;

/// One row version as an index reads it: its place, its id, its version and its column values.
/// The typed store's rows and the SQL store's events both present themselves this way.
pub trait RowImage {
    fn place(&self) -> &[u8];
    fn id(&self) -> &[u8];
    fn version(&self) -> VersionId;
    /// The value of `column`; `Null` where the version has none.
    fn field(&self, column: &str) -> FieldValue<'_>;

    fn append_ordered_field(&self, column: &str, key: &mut Vec<u8>) -> bool {
        ordered_field(&self.field(column), key)
    }

    fn spatial(&self, column: &str) -> SpatialImage<'_> {
        match self.field(column) {
            FieldValue::Point { lon, lat } => SpatialImage::Point { lon, lat },
            FieldValue::Geometry(wkb) => SpatialImage::Shape(wkb),
            _ => SpatialImage::Null,
        }
    }

    fn sql_vector(&self, _column: &str) -> Option<SqlVector> { None }
}

/// SQL's row scalar reads the original numbers while the shared router places the scaled float32 operand.
pub enum SqlVector {
    Numeric { exact: Vec<f64>, routing: Vec<f32> },
    Null,
    Residual,
}

/// How a vector index places a vector: a router generation committed as rows (round-27 E2), or the flat routing of a
/// place below the minimum population, which every vector shares.
pub trait VectorRouting {
    /// The router generation in force; entries are keyed by it, so a new generation is a new set of entries.
    fn generation(&self) -> u64;
    /// The cell path of `vector`, coarsest level first. Depth grows with the place's population.
    fn route(&self, vector: &[f32]) -> Vec<u32>;
}

/// The routing of a place with no router: one cell, generation zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlatRouting;

impl VectorRouting for FlatRouting {
    fn generation(&self) -> u64 { 0 }

    fn route(&self, _vector: &[f32]) -> Vec<u32> { Vec::new() }
}

/// What an index keys, and so what its entries are. The four kinds differ only in key, payload, group bound and
/// residual check (round-27 converged 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Ordered(Ordered),
    /// One document entry per version (its token count) and one term entry per distinct token (its frequency).
    Text { column: String, analyzer: Analyzer },
    /// Text keyed by the physical SQL row IID.
    SqlText { column: String, analyzer: Analyzer },
    /// Spatial postings keyed by the declared cell or cover encoding.
    Spatial { column: String, encoding: SpatialEncoding },
    /// One entry per version that holds a vector, which is finite and not all zero ([`Projection::unindexed`]), keyed by its router generation and cell path.
    /// The declared column width and the cell and code recipe are part of the projection's identity.
    Vector { column: String, dimensions: u16, encoding: VectorEncoding, router: RouterScheme },
}

/// The spatial posting format selected by the declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SpatialEncoding {
    TypedPoint,
    SqlCover { spec: Vec<u8> },
}

/// The vector operands and postings selected by the declaration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VectorEncoding {
    Typed { model: Option<String> },
    SqlCosine,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Clone)))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ordered {
    /// One entry per version, keyed by the indexed columns.
    Rows { columns: Vec<String> },
    /// One assertion per effective valid slice, with its version and expiry.
    SlicedRows { columns: Vec<String> },
    /// Sliced rows ordered by the SQL key codec, including SQL's unordered and null atoms.
    SqlRows { columns: Vec<String> },
    /// Signed valid slices, keyed by the group fields.
    Total { group_by: Vec<String> },
    /// A total that retains the admitted summary of an erased contribution.
    KeptTotal { group_by: Vec<String> },
    /// An expiring event contributes until its payload-free summary takes over.
    ExpiryFoldedTotal { group_by: Vec<String>, keeps_erased: bool },
}

impl Ordered {
    fn columns(&self) -> &[String] {
        match self {
            Self::Rows { columns } | Self::SlicedRows { columns } | Self::SqlRows { columns } => columns,
            Self::Total { group_by } | Self::KeptTotal { group_by } | Self::ExpiryFoldedTotal { group_by, .. } => group_by,
        }
    }

    /// The form that the key of an entry holds [`Self::columns`] in. A total keeps the bits of a NaN in its group.
    pub(crate) fn key_form(&self) -> KeyForm {
        KeyForm(match self {
            Self::Total { .. } | Self::KeptTotal { .. } | Self::ExpiryFoldedTotal { .. } => Form::Retained,
            Self::Rows { .. } | Self::SlicedRows { .. } | Self::SqlRows { .. } => Form::Ordered,
        })
    }
}

/// How the entries of one projection hold their key columns. Only [`Projection::key_form`] gives one, so the reader of an
/// entry has the form that its writer had.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyForm(Form);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    Ordered,
    Retained,
}

impl KeyForm {
    fn append(self, row: &dyn RowImage, column: &str, key: &mut Vec<u8>) -> bool {
        match self.0 {
            Form::Ordered => row.append_ordered_field(column, key),
            Form::Retained => retained_field(&row.field(column), key),
        }
    }

    pub(crate) fn split(self, key: &[u8]) -> Option<(OrderedField, &[u8])> {
        match self.0 {
            Form::Ordered => split_ordered_field(key),
            Form::Retained => split_retained_field(key),
        }
    }
}

/// The key before a vector cell path, row id, version and valid slice.
pub fn vector_flat_range(place: &[u8]) -> KeyRange {
    vector_generation_range(place, FlatRouting.generation())
}

pub fn vector_generation_range(place: &[u8], generation: u64) -> KeyRange {
    prefix_range(vector_generation_prefix(place, generation))
}

pub fn vector_generation_prefix(place: &[u8], generation: u64) -> Vec<u8> {
    let mut prefix = place_prefix(place, size_of::<u64>());
    prefix.extend_from_slice(&generation.to_be_bytes());
    prefix
}

fn place_prefix(place: &[u8], tail: usize) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(projection_step::entry_capacity_hint(place.len(), tail, 2));
    ordered_bytes(place, &mut prefix);
    prefix
}

pub(crate) fn group_prefix(place: &[u8], fields: usize) -> Vec<u8> {
    place_prefix(place, field_room(fields))
}

/// Eight generation bytes, one path length byte and four bytes per cell.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        9 + 4 * (path.len() as int) <= usize::MAX ==> out == 9 + 4 * path.len(),
        9 + 4 * (path.len() as int) > usize::MAX ==> out == usize::MAX,
))]
fn cell_bytes(path: &[u32]) -> usize {
    if path.len() <= (usize::MAX - 9) / 4 {
        9 + 4 * path.len()
    } else {
        usize::MAX
    }
}

fn append_cell_path(key: &mut Vec<u8>, path: &[u32]) {
    key.push(projection_step::cell_path_len_u8(path.len()));
    for cell in path { key.extend_from_slice(&cell.to_be_bytes()); }
}

pub fn vector_cell_prefix(place: &[u8], generation: u64, path: &[u32]) -> Vec<u8> {
    let mut prefix = place_prefix(place, cell_bytes(path));
    prefix.extend_from_slice(&generation.to_be_bytes());
    append_cell_path(&mut prefix, path);
    prefix
}

/// Outside the committed log-position domain and disjoint from all model generations.
pub const SQL_VECTOR_EXCEPTIONS: u64 = u64::MAX;
pub const SQL_VECTOR_NULL: u8 = 0;
pub const SQL_VECTOR_RESIDUAL: u8 = 1;
const SQL_VECTOR_RECIPE: &[u8] = b"sql-cosine-f64-with-flat-exceptions-v1";

/// The leading byte of a text document entry's key after its place and partitions.
pub const TEXT_DOCUMENT: u8 = 0;
/// The leading byte of a text term entry's key after its place and partitions.
pub const TEXT_TERM: u8 = 1;

/// Learned place cells with ordered generation and path keys, and a data-independent one-bit code.
const VECTOR_RECIPE: &[u8] = b"place-ivf-v1/one-bit-sign-v1";

/// The widest vector a projection and its router can encode.
pub const MAX_DIMENSIONS: u16 = 4096;

pub use super::sum_coverage::SumColumn;

impl SumColumn {
    pub(super) fn unscaled(&self, row: &dyn RowImage) -> i128 {
        match (self, row.field(self.name())) {
            (Self::Int64(_), FieldValue::Int64(value)) => i128::from(value),
            (Self::Decimal { .. }, FieldValue::Decimal(value)) => value,
            _ => 0,
        }
    }
}

/// One declared index with its full identity (wave 46 I2): what it keys, the filter fields its entries carry for a
/// check during the scan, the partition fields that lead its keys after the place, and the exact fixed-scale columns its
/// summaries sum. A vector read's recall is a default outside the identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    pub kind: Kind,
    pub filters: Vec<String>,
    pub partitions: Vec<String>,
    pub sums: Vec<SumColumn>,
    /// The typed storage recipe for key encoding and substituted backfill values.
    pub typed_recipe: Option<[u8; 32]>,
}

struct EntryFrame {
    prefix: Vec<u8>,
    filters: Vec<u8>,
    id: Vec<u8>,
}

/// Leave the version, slice and expiry to the signer, but budget their bytes when allocating the buffers.
#[derive(Clone, Copy)]
pub(crate) struct PostingTail {
    key: usize,
    payload: usize,
}

impl PostingTail {
    const NONE: Self = Self { key: 0, payload: 0 };
    pub(crate) const SLICE_BYTES: usize = 2 * size_of::<i64>();
    pub(crate) const SLICED: Self = Self {
        key: VersionId::ENCODED + Self::SLICE_BYTES,
        payload: size_of::<i64>(),
    };
}

fn joined<const N: usize>(parts: [&[u8]; N], tail: usize) -> Vec<u8> {
    let capacity = parts.iter().fold(tail, |room, part| projection_step::entry_capacity_hint(room, part.len(), 0));
    let mut buffer = Vec::with_capacity(capacity);
    for part in parts { buffer.extend_from_slice(part); }
    buffer
}

/// One tag and a fixed-width word per ordinary numeric field.
/// Variable-width fields can still grow the buffer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        9 * (count as int) <= usize::MAX ==> out == 9 * count,
        9 * (count as int) > usize::MAX ==> out == usize::MAX,
))]
fn field_room(count: usize) -> usize {
    if count <= usize::MAX / 9 {
        9 * count
    } else {
        usize::MAX
    }
}

/// The entries one row version derives, before they are signed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Derived {
    pub entries: Vec<(Vec<u8>, Vec<u8>, Summary)>,
}

type PostingBody = (Vec<u8>, Vec<u8>, Summary);

/// Ordered and vector projections emit at most one posting per version.
/// Only text and spatial projections need a collection while signing.
pub(crate) enum Postings {
    Single(Option<PostingBody>),
    Many(Derived),
}

impl Postings {
    pub(crate) fn as_mut_slice(&mut self) -> &mut [PostingBody] {
        match self {
            Self::Single(entry) => entry.as_mut_slice(),
            Self::Many(derived) => &mut derived.entries,
        }
    }

    pub(crate) fn append_signed(self, out: &mut Vec<SignedEntry>, mut sign: impl FnMut(PostingBody) -> SignedEntry) {
        match self {
            Self::Single(None) => {}
            Self::Single(Some(entry)) => out.push(sign(entry)),
            Self::Many(derived) => out.extend(derived.entries.into_iter().map(sign)),
        }
    }
}

#[cfg(feature = "sim")]
thread_local! {
    static OTHER_BUILD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// While it lives, this thread names each text declaration as another known build does, and knows this build's name as another's.
#[cfg(feature = "sim")]
pub struct OtherBuild(());

#[cfg(feature = "sim")]
impl OtherBuild {
    pub fn enter() -> Self {
        assert!(!OTHER_BUILD.replace(true), "this thread runs as the other build already");
        Self(())
    }
}

#[cfg(feature = "sim")]
impl Drop for OtherBuild {
    fn drop(&mut self) { OTHER_BUILD.set(false); }
}

impl Projection {
    /// The form that the key of an entry holds the columns of the projection in, after its partitions.
    pub fn key_form(&self) -> KeyForm {
        match &self.kind {
            Kind::Ordered(ordered) => ordered.key_form(),
            Kind::Text { .. } | Kind::SqlText { .. } | Kind::Spatial { .. } | Kind::Vector { .. } => KeyForm(Form::Ordered),
        }
    }

    /// The two expiry-folding projections admitted by typed whole-row unit coverage.
    pub fn is_expiry_folded_count(identity: &[u8; 32]) -> bool {
        use std::sync::LazyLock;

        static IDENTITIES: LazyLock<[[u8; 32]; 2]> = LazyLock::new(|| {
            [false, true].map(|keeps_erased| Projection {
                kind: Kind::Ordered(Ordered::ExpiryFoldedTotal { group_by: Vec::new(), keeps_erased }),
                filters: Vec::new(),
                partitions: Vec::new(),
                sums: Vec::new(),
                typed_recipe: None,
            }.identity())
        });
        IDENTITIES.contains(identity)
    }

    /// The digest of the projection's identity: two projections with one digest derive the same entries from every row
    /// version. A generation is named by it.
    pub fn identity(&self) -> [u8; 32] {
        let own = self.identity_by(rtdb_text::ANALYZER_VERSION, None);
        #[cfg(feature = "sim")]
        if OTHER_BUILD.get() { return self.known_identities().find(|identity| *identity != own).unwrap_or(own); }
        own
    }

    /// The identities that other builds give to this text declaration, whose analyzers split its words otherwise. Their
    /// sections and counts never answer for this build's. A replay knows by them what a record of such a build names.
    pub fn other_identities(&self) -> Vec<[u8; 32]> {
        if !projection_step::projection_has_text_kind(
            matches!(self.kind, Kind::Text { .. }),
            matches!(self.kind, Kind::SqlText { .. }),
        ) {
            return Vec::new();
        }
        let own = self.identity();
        self.known_identities().filter(|identity| *identity != own).collect()
    }

    fn known_identities(&self) -> impl Iterator<Item = [u8; 32]> {
        rtdb_text::KNOWN_ANALYZERS.iter().map(|(version, tables)| self.identity_by(*version, *tables))
    }

    /// The identity under one analyzer. `tables` is what a build named that took its letters from another standard library.
    fn identity_by(&self, analyzer_version: i32, tables: Option<[u8; 3]>) -> [u8; 32] {
        let mut digest = Sha256::new_with_prefix(b"rtdb.index.v1/projection\0");
        self.hash_kind(&mut digest, analyzer_version, tables);
        self.hash_fields_and_sums(&mut digest);
        if let Some(recipe) = self.typed_recipe {
            digest.update(recipe);
        }
        let declared: [u8; 32] = digest.finalize().into();
        self.finalize_identity(declared)
    }

    fn hash_kind(&self, digest: &mut Sha256, analyzer_version: i32, tables: Option<[u8; 3]>) {
        match &self.kind {
            Kind::Ordered(ordered) => hash_ordered_kind(digest, ordered),
            Kind::Text { column, analyzer } | Kind::SqlText { column, analyzer } => {
                hash_text(digest, column, analyzer.name(), analyzer_version, tables);
            }
            Kind::Spatial { column, .. } => {
                digest.update([3]);
                hash_field(digest, column);
                hash_field(digest, rtdb_geometry::cells::RECIPE);
            }
            Kind::Vector { column, dimensions, router, .. } => {
                digest.update([4]);
                hash_field(digest, column);
                digest.update(dimensions.to_be_bytes());
                let RouterScheme::LearnedPerPartition = router;
                digest.update(VECTOR_RECIPE);
            }
        }
    }

    fn hash_fields_and_sums(&self, digest: &mut Sha256) {
        for fields in [&self.filters, &self.partitions] {
            digest.update((fields.len() as u64).to_be_bytes());
            for field in fields { hash_field(digest, field); }
        }
        digest.update((self.sums.len() as u64).to_be_bytes());
        for sum in &self.sums { hash_field(digest, sum.name()); }
        self.hash_decimal_sums(digest);
    }

    fn hash_decimal_sums(&self, digest: &mut Sha256) {
        if self.sums.iter().any(|sum| decimal_shape(sum).is_some()) {
            digest.update(b"rtdb.index.v1/decimal-sums\0");
            for sum in &self.sums {
                digest.update(projection_step::sum_bytes(decimal_shape(sum)));
            }
        }
    }

    fn finalize_identity(&self, declared: [u8; 32]) -> [u8; 32] {
        match &self.kind {
            Kind::SqlText { .. } => Sha256::new_with_prefix(b"rtdb.index.v1/sql-row-iid\0")
                .chain_update(declared).finalize().into(),
            Kind::Vector { encoding, .. } => vector_identity(encoding, declared),
            Kind::Spatial { encoding: SpatialEncoding::SqlCover { spec }, .. } => {
                Sha256::new_with_prefix(b"rtdb.index.v2/sql-spatial-iid\0")
                    .chain_update(declared).chain_update(rtdb_geometry::spatial_index::ENCODING)
                    .chain_update(spec).finalize().into()
            }
            Kind::Ordered(_) | Kind::Text { .. } | Kind::Spatial { encoding: SpatialEncoding::TypedPoint, .. } => declared,
        }
    }

    /// The key prefix of a place's entries: the ordered place, then each partition field's ordered value. `None` where
    /// a partition value is of a type no key holds, so the version derives no entry.
    fn prefix(&self, row: &dyn RowImage, tail: usize) -> Option<Vec<u8>> {
        let mut prefix = place_prefix(row.place(), tail);
        for partition in &self.partitions {
            if !row.append_ordered_field(partition, &mut prefix) { return None; }
        }
        Some(prefix)
    }

    /// SQL spatial filters use the row's SQL atom codec, including its unordered sentinel.
    /// Typed filters retain the stored field bits, including NaN payloads.
    fn filter_payload(&self, row: &dyn RowImage, tail: usize) -> Vec<u8> {
        let form = match self.kind {
            Kind::Spatial { encoding: SpatialEncoding::SqlCover { .. }, .. } => KeyForm(Form::Ordered),
            Kind::Ordered(_) | Kind::Text { .. } | Kind::SqlText { .. } | Kind::Vector { .. }
            | Kind::Spatial { encoding: SpatialEncoding::TypedPoint, .. } => KeyForm(Form::Retained),
        };
        let mut payload = Vec::with_capacity(field_room(self.filters.len()).saturating_add(tail));
        for filter in &self.filters {
            if !form.append(row, filter, &mut payload) {
                retained_field(&FieldValue::Null, &mut payload);
            }
        }
        payload
    }

    /// One row, `length`, and each measure's unscaled coefficient. Null contributes zero.
    fn contribution(&self, row: &dyn RowImage, length: i64) -> Summary {
        let sums = self.sums.iter().map(|column| column.unscaled(row)).collect();
        Summary { rows: 1, length, sums }
    }

    /// The parts shared by multiple entries of a text or spatial projection.
    fn frame(&self, row: &dyn RowImage) -> Option<EntryFrame> {
        let prefix = self.prefix(row, 0)?;
        let id = ordered_component(row.id());
        Some(EntryFrame { prefix, filters: self.filter_payload(row, 0), id })
    }

    fn derive_ordered(&self, ordered: &Ordered, row: &dyn RowImage, tail: PostingTail) -> Option<PostingBody> {
        let form = ordered.key_form();
        let id = row.id();
        let fields = field_room(self.partitions.len().saturating_add(ordered.columns().len()));
        let room = projection_step::entry_capacity_hint(id.len().saturating_add(2), fields, tail.key);
        let mut key = self.prefix(row, room)?;
        for column in ordered.columns() {
            if !form.append(row, column, &mut key) { return None; }
        }
        key.reserve(id.len().saturating_add(2));
        ordered_bytes(id, &mut key);
        let filters = self.filter_payload(row, tail.payload);
        Some((key, filters, self.contribution(row, 0)))
    }

    /// The entries of one row version: a deterministic function of the version, the projection and, for a vector
    /// index, the router generation in force. No I/O, no clock.
    pub fn derive(&self, row: &dyn RowImage, routing: &dyn VectorRouting) -> Derived {
        match self.postings(row, routing, PostingTail::NONE) {
            Postings::Single(entry) => Derived { entries: entry.into_iter().collect() },
            Postings::Many(derived) => derived,
        }
    }

    pub(crate) fn postings(&self, row: &dyn RowImage, routing: &dyn VectorRouting, tail: PostingTail) -> Postings {
        match &self.kind {
            Kind::Ordered(ordered) => Postings::Single(self.derive_ordered(ordered, row, tail)),
            Kind::Text { column, analyzer } | Kind::SqlText { column, analyzer } => {
                Postings::Many(self.derive_text(column, *analyzer, row, tail))
            }
            Kind::Spatial { column, .. } => Postings::Many(self.derive_spatial(column, row, tail)),
            Kind::Vector { column, dimensions, encoding, .. } => {
                Postings::Single(self.derive_vector(column, *dimensions, encoding, row, routing, tail))
            }
        }
    }

    fn derive_text(&self, column: &str, analyzer: Analyzer, row: &dyn RowImage, tail: PostingTail) -> Derived {
        let Some(EntryFrame { prefix, filters, id }) = self.frame(row) else { return Derived::default() };
        let text = match row.field(column) { FieldValue::Utf8(text) => text, _ => "" };
        let (length, frequencies) = analyze_document(analyzer, text);
        let mut entries = Vec::with_capacity(projection_step::text_entry_count(frequencies.len()));
        let key = joined([&prefix, &[TEXT_DOCUMENT], &id], tail.key);
        let document = joined([&filters], tail.payload);
        entries.push((key, document, self.contribution(row, i64::from(length))));
        let fixed = projection_step::entry_capacity_hint(prefix.len(), id.len(), tail.key);
        for (term, frequency) in frequencies {
            let mut key = Vec::with_capacity(projection_step::entry_capacity_hint(fixed, term.len(), 3));
            key.extend_from_slice(&prefix);
            key.push(TEXT_TERM);
            ordered_bytes(term.as_bytes(), &mut key);
            key.extend_from_slice(&id);
            let payload = joined([&filters, &frequency.to_be_bytes(), &length.to_be_bytes()], tail.payload);
            entries.push((key, payload, Summary { rows: 1, length: i64::from(frequency), sums: vec![0; self.sums.len()] }));
        }
        Derived { entries }
    }

    fn derive_spatial(&self, column: &str, row: &dyn RowImage, tail: PostingTail) -> Derived {
        let Some(EntryFrame { prefix, filters, id }) = self.frame(row) else { return Derived::default() };
        let mut entries = Vec::new();
        row.spatial(column).project(|key, residual| {
            let payload = joined([&filters, residual], tail.payload);
            entries.push((joined([&prefix, key, &id], tail.key), payload, self.contribution(row, 0)));
        });
        Derived { entries }
    }

    fn derive_vector(
        &self,
        column: &str,
        dimensions: u16,
        encoding: &VectorEncoding,
        row: &dyn RowImage,
        routing: &dyn VectorRouting,
        tail: PostingTail,
    ) -> Option<PostingBody> {
        let generation = routing.generation();
        let posting = vector_posting(row, column, dimensions, encoding, generation)?;
        let id = row.id();
        let id_len = id.len().saturating_add(2);
        let mut key = self.prefix(row, projection_step::entry_capacity_hint(id_len, cell_bytes(&[]), tail.key))?;
        let body = match &posting {
            VectorPosting::Cell { point, exact } => size_of_val(exact.as_slice()).saturating_add(binary_code_bytes(point).len()),
            VectorPosting::Exception(_) => 0,
        };
        let mut payload = self.filter_payload(row, body.saturating_add(tail.payload));
        match posting {
            VectorPosting::Cell { point, exact } => {
                let path = routing.route(&point);
                key.reserve_exact(projection_step::entry_capacity_hint(id_len, cell_bytes(&path), tail.key));
                key.extend_from_slice(&generation.to_be_bytes());
                append_cell_path(&mut key, &path);
                payload.reserve_exact(body.saturating_add(tail.payload));
                for component in exact { payload.extend_from_slice(&component.to_be_bytes()); }
                payload.extend(binary_code_bytes(&point));
            }
            VectorPosting::Exception(tag) => {
                key.extend_from_slice(&SQL_VECTOR_EXCEPTIONS.to_be_bytes());
                key.push(tag);
            }
        }
        ordered_bytes(id, &mut key);
        Some((key, payload, self.contribution(row, 0)))
    }

    /// Why this index cannot hold `row`, so that its build stops there: the row has a vector, and no distance to any probe.
    /// `None` where the index holds the row, or holds nothing of it because its vector is null. An index of SQL has an entry
    /// for each row, and its search refuses one without a distance.
    pub fn unindexed(&self, row: &dyn RowImage) -> Option<Anomaly> {
        let Kind::Vector { column, dimensions, encoding: VectorEncoding::Typed { .. }, .. } = &self.kind else { return None };
        let FieldValue::Vector(vector) = row.field(column) else { return None };
        crate::vector_check::undirected(vector.iter().copied(), usize::from(*dimensions))
    }

    /// Append the entries a commit at position `at` and system time `time` writes for one row.
    /// Retractions of the version it supersedes or deletes (`before`) precede assertions of the version it puts (`after`).
    pub fn delta(
        &self, (at, time): (u64, i64), before: Option<&dyn RowImage>, after: Option<&dyn RowImage>, routing: &dyn VectorRouting,
        signed: &mut Vec<SignedEntry>,
    ) {
        for (sign, row) in [(Sign::Minus, before), (Sign::Plus, after)] {
            let Some(row) = row else { continue };
            let version = row.version();
            self.postings(row, routing, PostingTail::NONE).append_signed(signed, |(key, payload, summary)| SignedEntry {
                key, version, at, time, sign, payload, summary,
            });
        }
    }

    /// Checks the column declarations and the domains encoded by a projection.
    pub fn validate(&self) -> Result<()> {
        self.validate_kind()?;
        self.validate_sums()?;
        self.validate_filters_and_partitions()
    }

    fn validate_kind(&self) -> Result<()> {
        match &self.kind {
            Kind::Ordered(ordered) => validate_ordered_kind(ordered),
            Kind::Spatial { column, encoding } => validate_spatial(column, encoding, self.partitions.len()),
            Kind::Text { column, .. } | Kind::SqlText { column, .. } => validate_name(column, false),
            Kind::Vector { column, dimensions, encoding, .. } => validate_vector_kind(column, *dimensions, encoding),
        }
    }

    fn validate_sums(&self) -> Result<()> {
        let mut sums = BTreeSet::new();
        for sum in &self.sums {
            validate_sum(sum)?;
            if !sums.insert(sum.name()) {
                return Err(invalid_projection("An index projection sums a column twice"));
            }
        }
        Ok(())
    }

    fn validate_filters_and_partitions(&self) -> Result<()> {
        validate_fields(&self.filters)?;
        validate_fields(&self.partitions)
    }
}

enum VectorPosting<'a> {
    Cell { point: Cow<'a, [f32]>, exact: Vec<f64> },
    Exception(u8),
}

fn vector_posting<'a>(
    row: &'a dyn RowImage, column: &str, dimensions: u16, encoding: &VectorEncoding, generation: u64,
) -> Option<VectorPosting<'a>> {
    match encoding {
        VectorEncoding::Typed { .. } => {
            let FieldValue::Vector(point) = row.field(column) else { return None };
            projection_step::vector_input_routable(point.len(), dimensions, routable(&point))
                .then_some(VectorPosting::Cell { point, exact: Vec::new() })
        }
        VectorEncoding::SqlCosine => {
            let value = row.sql_vector(column)?;
            // A Cell decision already proves the routing point's width and direction.
            match (answer_rules::posting(sql_operand(&value), usize::from(dimensions), generation == 0), value) {
                (Posting::Cell, SqlVector::Numeric { exact, routing }) => {
                    Some(VectorPosting::Cell { point: Cow::Owned(routing), exact })
                }
                (Posting::Flat, _) => None,
                (Posting::Null, _) => Some(VectorPosting::Exception(projection_step::sql_vector_exception_tag(true))),
                (Posting::Residual, _) | (Posting::Cell, SqlVector::Null | SqlVector::Residual) => {
                    Some(VectorPosting::Exception(projection_step::sql_vector_exception_tag(false)))
                }
            }
        }
    }
}

fn sql_operand(value: &SqlVector) -> Operand {
    match value {
        SqlVector::Null => Operand::Null,
        SqlVector::Residual => Operand::Other,
        SqlVector::Numeric { routing: point, .. } => Operand::Vector { components: point.len(), routable: routable(point) },
    }
}

fn vector_identity(encoding: &VectorEncoding, declared: [u8; 32]) -> [u8; 32] {
    match encoding {
        VectorEncoding::SqlCosine => {
            Sha256::new_with_prefix(b"rtdb.index.v1/sql-row-iid\0")
                .chain_update(declared).chain_update(SQL_VECTOR_RECIPE).finalize().into()
        }
        VectorEncoding::Typed { model: Some(model) } => {
            let mut named = Sha256::new_with_prefix(b"rtdb.index.v1/embedding-model\0").chain_update(declared);
            hash_field(&mut named, model);
            named.finalize().into()
        }
        VectorEncoding::Typed { model: None } => declared,
    }
}

fn hash_text(digest: &mut Sha256, column: &str, analyzer: &str, version: i32, tables: Option<[u8; 3]>) {
    digest.update([2]);
    hash_field(digest, column);
    hash_field(digest, analyzer);
    digest.update(version.to_be_bytes());
    if let Some(tables) = tables {
        hash_field(digest, "rtdb.index.v1/unicode-tables");
        digest.update(tables);
    }
}

fn validate_spatial(column: &str, encoding: &SpatialEncoding, partitions: usize) -> Result<()> {
    if !projection_step::spatial_layout(matches!(encoding, SpatialEncoding::SqlCover { .. }), partitions) {
        return Err(invalid_projection("SQL spatial postings require the cover key immediately after the place"));
    }
    validate_name(column, false)
}

fn validate_sum(sum: &SumColumn) -> Result<()> {
    if sum.name().is_empty() {
        return Err(invalid_projection("An index projection has an empty sum column declaration"));
    }
    if !projection_step::sum_shape_valid(decimal_shape(sum)) {
        return Err(invalid_projection("An index projection has an invalid Decimal precision or scale"));
    }
    Ok(())
}

fn validate_fields(fields: &[String]) -> Result<()> {
    if fields.iter().any(String::is_empty) {
        return Err(invalid_projection("An index projection has an empty filter or partition column declaration"));
    }
    let unique = fields.iter().collect::<BTreeSet<_>>().len();
    if !projection_step::fields_all_distinct(unique, fields.len()) {
        return Err(invalid_projection("An index projection repeats a filter or partition column"));
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *ordered {
        Ordered::Rows { .. } => OrderedVariant::Rows,
        Ordered::Total { .. } => OrderedVariant::Total,
        Ordered::SlicedRows { .. } => OrderedVariant::SlicedRows,
        Ordered::KeptTotal { .. } => OrderedVariant::KeptTotal,
        Ordered::SqlRows { .. } => OrderedVariant::SqlRows,
        Ordered::ExpiryFoldedTotal { keeps_erased, .. } => OrderedVariant::ExpiryFolded { keeps_erased },
    },
))]
fn ordered_variant(ordered: &Ordered) -> OrderedVariant {
    match ordered {
        Ordered::Rows { .. } => OrderedVariant::Rows,
        Ordered::Total { .. } => OrderedVariant::Total,
        Ordered::SlicedRows { .. } => OrderedVariant::SlicedRows,
        Ordered::KeptTotal { .. } => OrderedVariant::KeptTotal,
        Ordered::SqlRows { .. } => OrderedVariant::SqlRows,
        Ordered::ExpiryFoldedTotal { keeps_erased, .. } => OrderedVariant::ExpiryFolded { keeps_erased: *keeps_erased },
    }
}

fn hash_ordered_kind(digest: &mut Sha256, ordered: &Ordered) {
    digest.update([projection_step::ordered_kind_tag(ordered_variant(ordered))]);
    let columns = ordered.columns();
    digest.update((columns.len() as u64).to_be_bytes());
    for column in columns { hash_field(digest, column); }
}

fn validate_ordered_kind(ordered: &Ordered) -> Result<()> {
    let fields = ordered.columns();
    if !projection_step::ordered_fields_valid(ordered_variant(ordered), fields.len(), fields.iter().any(String::is_empty)) {
        return Err(invalid_projection("An index projection has an empty column or model declaration"));
    }
    Ok(())
}

fn validate_vector_kind(column: &str, dimensions: u16, encoding: &VectorEncoding) -> Result<()> {
    if !projection_step::vector_dimensions_valid(dimensions, MAX_DIMENSIONS) {
        return Err(invalid_projection("An index projection has an invalid vector dimension"));
    }
    let empty_model = matches!(encoding, VectorEncoding::Typed { model: Some(model) } if model.is_empty());
    validate_name(column, empty_model)
}

fn validate_name(column: &str, empty_model: bool) -> Result<()> {
    if !projection_step::declaration_valid(column.is_empty(), empty_model) {
        return Err(invalid_projection("An index projection has an empty column or model declaration"));
    }
    Ok(())
}

fn invalid_projection(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PROJECTION, message)
}

/// Whether a router can place a vector: its components are finite and not all zero.
fn routable(vector: &[f32]) -> bool {
    matches!(crate::vector_check::direction_of(vector.iter().copied()), crate::direction::Direction::Given)
}

/// The document length and term frequencies shared by stored and staged text versions.
pub fn analyze_document(analyzer: Analyzer, text: &str) -> (u32, BTreeMap<String, u32>) {
    let mut frequencies = BTreeMap::<String, u32>::new();
    let mut length = 0u32;
    analyzer.visit_tokens(text, |token| {
        if let Some(frequency) = frequencies.get_mut(token) {
            *frequency = projection_step::saturating_inc_u32(*frequency);
        } else {
            frequencies.insert(token.to_owned(), 1);
        }
        length = projection_step::saturating_inc_u32(length);
    });
    (length, frequencies)
}

/// The data-independent one-bit code of a vector: one bit per component, set where the component is positive, packed
/// most significant bit first. Exact distances are re-scored from the row; the code only orders candidates.
pub fn binary_code(vector: &[f32]) -> Vec<u8> {
    binary_code_bytes(vector).collect()
}

fn binary_code_bytes(vector: &[f32]) -> impl ExactSizeIterator<Item = u8> + '_ {
    vector.chunks(8).map(|components| {
        (0u8..8).zip(components)
            .fold(0_u8, |code, (index, component)| projection_step::binary_code_bit(code, index, *component > 0.0))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::section::WideSummary;

    struct Version {
        place: Vec<u8>,
        id: Vec<u8>,
        digest: u8,
        fields: BTreeMap<&'static str, Owned>,
    }

    enum Owned {
        Int(i64),
        Text(&'static str),
        Point(f64, f64),
        Vector(Vec<f32>),
    }

    impl RowImage for Version {
        fn place(&self) -> &[u8] { &self.place }
        fn id(&self) -> &[u8] { &self.id }
        fn version(&self) -> VersionId { VersionId { iid: [self.digest; 16], system_from: i64::from(self.digest), version: 0, ordinal: 0 } }
        fn field(&self, column: &str) -> FieldValue<'_> {
            match self.fields.get(column) {
                None => FieldValue::Null,
                Some(Owned::Int(value)) => FieldValue::Int64(*value),
                Some(Owned::Text(text)) => FieldValue::Utf8(text),
                Some(Owned::Point(lon, lat)) => FieldValue::Point { lon: *lon, lat: *lat },
                Some(Owned::Vector(vector)) => FieldValue::Vector(Cow::Borrowed(vector)),
            }
        }

        fn sql_vector(&self, column: &str) -> Option<SqlVector> {
            Some(match self.fields.get(column) {
                None => SqlVector::Null,
                Some(Owned::Vector(point)) => SqlVector::Numeric {
                    exact: point.iter().map(|&v| f64::from(v) * 1.0000000001).collect(),
                    routing: point.clone(),
                },
                Some(_) => SqlVector::Residual,
            })
        }
    }

    fn version(digest: u8, fields: impl IntoIterator<Item = (&'static str, Owned)>) -> Version {
        Version { place: b"tenant".to_vec(), id: b"row".to_vec(), digest, fields: fields.into_iter().collect() }
    }

    fn projection(kind: Kind) -> Projection {
        Projection { kind, filters: Vec::new(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None }
    }

    #[test]
    fn an_ordered_entry_leads_with_its_place_then_its_values_then_its_id() {
        let ordered = projection(Kind::Ordered(Ordered::Rows { columns: vec!["rank".to_owned()] }));
        let low = ordered.derive(&version(1, [("rank", Owned::Int(1))]), &FlatRouting);
        let high = ordered.derive(&version(2, [("rank", Owned::Int(2))]), &FlatRouting);
        assert_eq!(low.entries.len(), 1);
        assert!(low.entries[0].0.starts_with(&ordered_component(b"tenant")));
        assert!(low.entries[0].0 < high.entries[0].0);
    }

    #[test]
    fn ordered_keys_keep_escaped_components_on_both_sides_of_variable_width_fields() {
        let mut row = version(1, [("part", Owned::Int(-9)), ("rank", Owned::Text("a very long\0variable-width column value"))]);
        row.place = b"a\0b".to_vec();
        row.id = b"x\0y".to_vec();
        let ordered = Projection {
            partitions: vec!["part".into()],
            ..projection(Kind::Ordered(Ordered::Rows { columns: vec!["rank".into()] }))
        };
        let mut expected = ordered_component(row.place());
        assert!(ordered_field(&row.field("part"), &mut expected));
        assert!(ordered_field(&row.field("rank"), &mut expected));
        expected.extend(ordered_component(row.id()));
        assert_eq!(ordered.derive(&row, &FlatRouting).entries[0].0, expected);
    }

    struct Learned;

    impl VectorRouting for Learned {
        fn generation(&self) -> u64 { 13 }
        fn route(&self, point: &[f32]) -> Vec<u32> {
            assert_eq!(point, &[1.0, -0.5]);
            vec![7, u32::MAX]
        }
    }

    fn vectors(encoding: VectorEncoding) -> Projection {
        Projection {
            filters: vec!["rank".into()],
            ..projection(Kind::Vector {
                column: "v".into(), dimensions: 2, encoding, router: RouterScheme::LearnedPerPartition,
            })
        }
    }

    #[test]
    fn singleton_postings_move_into_the_section_with_original_key_and_payload_storage() {
        let row = version(1, [("rank", Owned::Int(5)), ("v", Owned::Vector(vec![1.0, -0.5]))]);
        let vector = vectors(VectorEncoding::Typed { model: None });
        assert!(matches!(vector.postings(&version(2, []), &FlatRouting, PostingTail::NONE), Postings::Single(None)));
        let ordered = Projection {
            filters: vec!["rank".into()],
            ..projection(Kind::Ordered(Ordered::Rows { columns: vec!["rank".into()] }))
        };
        for projection in [ordered, vector, vectors(VectorEncoding::SqlCosine)] {
            let mut postings = projection.postings(&row, &Learned, PostingTail::NONE);
            assert!(matches!(postings, Postings::Single(Some(_))));
            let [(key, payload, _)] = postings.as_mut_slice() else { panic!("one posting") };
            let storage = (key.as_ptr(), payload.as_ptr());
            let mut entries = Vec::new();
            postings.append_signed(&mut entries, |(key, payload, summary)| SignedEntry {
                key, payload, summary, version: row.version(), sign: Sign::Minus, at: 5, time: 12,
            });
            let [entry] = entries.as_slice() else { panic!("one entry") };
            assert_eq!(storage, (entry.key.as_ptr(), entry.payload.as_ptr()));
            let mut delta = Vec::new();
            projection.delta((5, 12), Some(&row), None, &Learned, &mut delta);
            assert_eq!(entries, delta);
        }
    }

    #[test]
    fn signing_has_room_for_version_slice_and_expiry_in_each_posting_buffer() {
        let check = |projection: &Projection, row: &Version, expected: usize| {
            let mut postings = projection.postings(row, &FlatRouting, PostingTail::SLICED);
            let entries = postings.as_mut_slice();
            assert_eq!(entries.len(), expected);
            assert_eq!(&*entries, projection.derive(row, &FlatRouting).entries.as_slice());
            for (key, payload, _) in entries {
                assert!(key.capacity() >= key.len() + VersionId::ENCODED + 16);
                assert!(payload.capacity() >= payload.len() + 8);
                let buffers = (key.as_ptr(), payload.as_ptr());
                row.version().encode(key);
                crate::section::ValidSlice { from: -15, to: 22 }.append(key);
                payload.extend_from_slice(&i64::MAX.to_be_bytes());
                assert_eq!(buffers, (key.as_ptr(), payload.as_ptr()));
            }
        };
        let mut row = version(1, [
            ("rank", Owned::Int(7)), ("body", Owned::Text("one two one")), ("at", Owned::Point(1.0, 0.5)),
            ("v", Owned::Vector(vec![1.0; usize::from(MAX_DIMENSIONS)])),
        ]);
        for encoding in [VectorEncoding::SqlCosine, VectorEncoding::Typed { model: None }] {
            let vector = Projection {
                filters: vec!["rank".into()],
                ..projection(Kind::Vector {
                    column: "v".into(), dimensions: MAX_DIMENSIONS, encoding, router: RouterScheme::LearnedPerPartition,
                })
            };
            check(&vector, &row, 1);
        }
        check(&vectors(VectorEncoding::SqlCosine), &version(2, []), 1);
        check(&projection(Kind::Ordered(Ordered::SlicedRows { columns: vec!["rank".into()] })), &row, 1);
        row.place = b"a\0b".to_vec();
        row.id = b"x\0y".to_vec();
        check(&projection(Kind::Spatial { column: "at".into(), encoding: SpatialEncoding::TypedPoint }), &row, 1);
        check(&projection(Kind::Text { column: "body".into(), analyzer: Analyzer::Simple }), &row, 3);
    }

    #[test]
    fn cell_bytes_counts_generation_length_and_each_cell() {
        assert_eq!(cell_bytes(&[]), 9);
        assert_eq!(cell_bytes(&[0, u32::MAX]), 17);
    }

    #[test]
    fn binary_code_restarts_at_the_high_bit_after_eight_components() {
        assert_eq!(binary_code(&[1., 0., -1., 0., 0., 0., 0., 1., 1.]), vec![0x81, 0x80]);
    }

    #[test]
    fn routed_vector_keys_and_payloads_keep_cell_filter_exact_sql_values_and_sign_bits() {
        let mut row = version(1, [("rank", Owned::Int(5)), ("v", Owned::Vector(vec![1.0, -0.5]))]);
        row.place = b"a\0b".to_vec();
        row.id = b"x\0y".to_vec();
        let mut key = ordered_component(row.place());
        key.extend_from_slice(&13u64.to_be_bytes());
        assert_eq!(vector_generation_prefix(row.place(), 13), key);
        key.push(2);
        key.extend_from_slice(&7u32.to_be_bytes());
        key.extend_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(vector_cell_prefix(row.place(), 13, &[7, u32::MAX]), key);
        key.extend(ordered_component(row.id()));
        for encoding in [VectorEncoding::SqlCosine, VectorEncoding::Typed { model: None }] {
            let mut payload = Vec::new();
            assert!(retained_field(&row.field("rank"), &mut payload));
            if encoding == VectorEncoding::SqlCosine {
                payload.extend_from_slice(&1.0000000001f64.to_be_bytes());
                payload.extend_from_slice(&(-0.50000000005f64).to_be_bytes());
            }
            payload.push(0x80);
            let entries = vectors(encoding).derive(&row, &Learned).entries;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].0, key);
            assert_eq!(entries[0].1, payload);
        }
    }

    #[test]
    fn sql_vector_exceptions_only_appear_in_the_flat_generation() {
        let sql = vectors(VectorEncoding::SqlCosine);
        for (fields, tag) in [
            (vec![], SQL_VECTOR_NULL),
            (vec![("v", Owned::Int(3))], SQL_VECTOR_RESIDUAL),
            (vec![("v", Owned::Vector(vec![1.0]))], SQL_VECTOR_RESIDUAL),
            (vec![("v", Owned::Vector(vec![0.0, -0.0]))], SQL_VECTOR_RESIDUAL),
            (vec![("v", Owned::Vector(vec![f32::NAN, 1.0]))], SQL_VECTOR_RESIDUAL),
        ] {
            let row = version(1, fields);
            let mut key = vector_generation_prefix(row.place(), SQL_VECTOR_EXCEPTIONS);
            key.push(tag);
            key.extend(ordered_component(row.id()));
            let entries = sql.derive(&row, &FlatRouting).entries;
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].0, key);
            assert_eq!(entries[0].1, sql.filter_payload(&row, 0));
            assert!(sql.derive(&row, &Learned).entries.is_empty());
        }
    }

    #[test]
    fn a_text_version_derives_one_document_entry_and_one_entry_per_distinct_term() {
        let text = projection(Kind::Text { column: "body".to_owned(), analyzer: Analyzer::Simple });
        let derived = text.derive(&version(1, [("body", Owned::Text("red fox red"))]), &FlatRouting);
        assert_eq!(derived.entries.len(), 3);
        let document = &derived.entries[0];
        assert_eq!(document.2.length, 3, "the document entry carries the token count");
        let red = derived.entries.iter().find(|(key, ..)| key.windows(3).any(|bytes| bytes == b"red")).unwrap();
        assert_eq!(red.2.length, 2, "a term entry carries its frequency");
    }

    #[test]
    fn document_counts_include_repeated_normalized_tokens_in_lexical_order() {
        let text = "Straße zinc STRASSE Blue blue Straße ﬁle file";
        assert_eq!(analyze_document(Analyzer::Standard, text), (8, BTreeMap::from([
            ("blue".into(), 2), ("file".into(), 2), ("strasse".into(), 3), ("zinc".into(), 1),
        ])));
        assert_eq!(analyze_document(Analyzer::Simple, "?!"), (0, BTreeMap::new()));
    }

    #[test]
    fn a_delta_retracts_the_superseded_version_and_asserts_the_new_one() {
        let ordered = Projection {
            sums: vec![SumColumn::Int64("rank".to_owned())],
            ..projection(Kind::Ordered(Ordered::Total { group_by: vec!["rank".to_owned()] }))
        };
        let before = version(1, [("rank", Owned::Int(4))]);
        let after = version(2, [("rank", Owned::Int(9))]);
        let mut delta = Vec::new();
        ordered.delta((7, 70), Some(&before), Some(&after), &FlatRouting, &mut delta);
        assert_eq!(delta.iter().map(|entry| (entry.sign, entry.version, entry.at)).collect::<Vec<_>>(), [
            (Sign::Minus, VersionId { iid: [1; 16], system_from: 1, version: 0, ordinal: 0 }, 7),
            (Sign::Plus, VersionId { iid: [2; 16], system_from: 2, version: 0, ordinal: 0 }, 7),
        ]);
        let net = delta.iter().fold(WideSummary::zero(1), |sum, entry| sum.add(&entry.signed_summary()));
        assert_eq!(rtdb_storage_encoding::exact_sum::coefficient::narrow(net.sums[0]), Some(5));
        delta.clear();
        ordered.delta((8, 80), Some(&after), None, &FlatRouting, &mut delta);
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].sign, Sign::Minus);
    }

    #[test]
    fn successive_deltas_append_to_the_same_section_in_commit_order() {
        let text = projection(Kind::Text { column: "body".into(), analyzer: Analyzer::Simple });
        let a = version(1, [("body", Owned::Text("one two one"))]);
        let b = version(2, [("body", Owned::Text("three"))]);
        let mut entries = Vec::with_capacity(10);
        let base = entries.as_ptr();
        text.delta((7, 70), None, Some(&a), &FlatRouting, &mut entries);
        text.delta((8, 80), Some(&a), Some(&b), &FlatRouting, &mut entries);
        text.delta((9, 90), None, None, &FlatRouting, &mut entries);
        text.delta((10, 100), Some(&b), None, &FlatRouting, &mut entries);
        assert_eq!(entries.as_ptr(), base);
        assert_eq!(entries.len(), 10);
        for (start, end, row, sign, at) in [
            (0, 3, &a, Sign::Plus, 7), (3, 6, &a, Sign::Minus, 8),
            (6, 8, &b, Sign::Plus, 8), (8, 10, &b, Sign::Minus, 10),
        ] {
            let expected = text.derive(row, &FlatRouting).entries;
            assert_eq!(expected.len(), end - start);
            for (actual, (key, payload, summary)) in entries[start..end].iter().zip(expected) {
                assert_eq!(actual, &SignedEntry { key, payload, summary, version: row.version(), sign, at, time: (at * 10) as i64 });
            }
        }
    }

    #[test]
    fn spatial_and_vector_versions_without_a_usable_value_derive_nothing() {
        let spatial = projection(Kind::Spatial { column: "at".to_owned(), encoding: SpatialEncoding::TypedPoint });
        assert_eq!(spatial.derive(&version(1, [("at", Owned::Point(2.35, 48.85))]), &FlatRouting).entries.len(), 1);
        assert!(spatial.derive(&version(1, [("at", Owned::Point(f64::NAN, 0.0))]), &FlatRouting).entries.is_empty());
        let vector = projection(Kind::Vector { column: "v".to_owned(), dimensions: 2, encoding: VectorEncoding::Typed { model: None }, router: crate::projection::RouterScheme::LearnedPerPartition });
        assert_eq!(vector.derive(&version(1, [("v", Owned::Vector(vec![0.5, -0.5]))]), &FlatRouting).entries.len(), 1);
        assert!(vector.derive(&version(1, [("v", Owned::Vector(vec![0.5]))]), &FlatRouting).entries.is_empty());
        assert!(vector.derive(&version(1, [("v", Owned::Vector(vec![0.0, -0.0]))]), &FlatRouting).entries.is_empty());
        assert_eq!(binary_code(&[1.0, -1.0, 0.0, 2.0, 0.0, 0.0, 0.0, 0.0, 3.0]), vec![0b1001_0000, 0b1000_0000]);
    }

    #[test]
    fn a_version_id_round_trips_its_fixed_width_encoding_in_order() {
        let low = VersionId { iid: [3; 16], system_from: -5, version: 0, ordinal: 2 };
        let high = VersionId { iid: [3; 16], system_from: 7, version: 0, ordinal: 0 };
        let tied = VersionId { version: 1, ..high };
        let mut first = Vec::new();
        let mut second = Vec::new();
        high.encode(&mut first);
        tied.encode(&mut second);
        assert!(high < tied);
        assert_ne!(first, second);
        for version in [low, high] {
            let mut bytes = Vec::new();
            version.encode(&mut bytes);
            assert_eq!(VersionId::decode(&bytes.try_into().unwrap()), version);
        }
        assert!(low < high);
    }

    #[test]
    fn decimal_measures_require_bounded_precision_and_scale() {
        let total = |precision, scale| Projection {
            sums: vec![SumColumn::Decimal { column: "cost".into(), precision, scale }],
            ..projection(Kind::Ordered(Ordered::Total { group_by: Vec::new() }))
        };
        for (precision, scale) in [(0, 0), (39, 0), (1, 2)] {
            assert_eq!(total(precision, scale).validate().unwrap_err().code, crate::errors::INVALID_PROJECTION);
        }
        assert!(total(1, 0).validate().is_ok());
        assert!(total(38, 38).validate().is_ok());
    }

    #[test]
    fn vector_dimensions_must_fit_the_router() {
        let vector = |dimensions| projection(Kind::Vector {
            column: "embedding".into(), dimensions, encoding: VectorEncoding::SqlCosine,
            router: RouterScheme::LearnedPerPartition,
        });
        for dimensions in [0, MAX_DIMENSIONS + 1] {
            assert_eq!(vector(dimensions).validate().unwrap_err().code, crate::errors::INVALID_PROJECTION);
        }
        assert!(vector(1).validate().is_ok());
        assert!(vector(MAX_DIMENSIONS).validate().is_ok());
    }

    #[test]
    fn sql_spatial_filters_cannot_precede_the_cover_key() {
        let mut sql = projection(Kind::Spatial {
            column: "geom".into(), encoding: SpatialEncoding::SqlCover { spec: b"\x01\x0dtagged-wkb-v1".to_vec() },
        });
        sql.filters.push("district".into());
        sql.validate().unwrap();
        let filtered = sql.identity();
        sql.partitions = std::mem::take(&mut sql.filters);
        assert_ne!(filtered, sql.identity());
        assert_eq!(sql.validate().unwrap_err().code, crate::errors::INVALID_PROJECTION);
    }

    #[test]
    fn filter_and_partition_lists_each_require_distinct_columns() {
        let base = projection(Kind::Spatial { column: "point".into(), encoding: SpatialEncoding::TypedPoint });
        let duplicated = vec!["region".into(), "zone".into(), "region".into()];
        let repeated_filter = Projection { filters: duplicated.clone(), ..base.clone() };
        let repeated_partition = Projection { partitions: duplicated, ..base };
        for projection in [repeated_filter, repeated_partition] {
            assert_eq!(projection.validate().unwrap_err().code, crate::errors::INVALID_PROJECTION);
        }
        let base = projection(Kind::Spatial { column: "point".into(), encoding: SpatialEncoding::TypedPoint });
        for empty in [
            Projection { filters: vec!["".into()], ..base.clone() },
            Projection { partitions: vec!["".into()], ..base.clone() },
            Projection { sums: vec![SumColumn::Int64("".into())], ..base },
        ] {
            assert_eq!(empty.validate().unwrap_err().code, crate::errors::INVALID_PROJECTION);
        }
    }

    #[test]
    fn a_text_identity_tells_apart_a_build_that_named_the_tables_of_its_compiler() {
        for kind in [
            Kind::Text { column: "body".to_owned(), analyzer: Analyzer::Simple },
            Kind::SqlText { column: "body".to_owned(), analyzer: Analyzer::Standard },
        ] {
            let text = projection(kind);
            assert_ne!(text.identity(), text.identity_by(rtdb_text::ANALYZER_VERSION, Some([18, 0, 0])));
        }
        let ordered = projection(Kind::Ordered(Ordered::Rows { columns: vec!["body".to_owned()] }));
        assert_eq!(ordered.identity(), ordered.identity_by(rtdb_text::ANALYZER_VERSION, Some([18, 0, 0])));
    }

    /// A head holds the counts of rows that are gone under these names, and nothing can count such rows again. Under another
    /// name the counts stay behind, and the total is wrong for good without an error. A build that has to rename such a total
    /// first moves the held counts, in heads and in records, to the new name.
    #[test]
    fn a_total_that_keeps_counts_of_gone_rows_is_never_renamed() {
        let name = |kind, sums| {
            let identity = Projection { sums, ..projection(Kind::Ordered(kind)) }.identity();
            u64::from_be_bytes(identity[..8].try_into().unwrap())
        };
        let kind = || vec!["kind".to_owned()];
        let int = || SumColumn::Int64("n".to_owned());
        let price = SumColumn::Decimal { column: "price".to_owned(), precision: 12, scale: 2 };
        assert_eq!(name(Ordered::ExpiryFoldedTotal { group_by: Vec::new(), keeps_erased: false }, Vec::new()), 0x0c9b_92b8_7e56_0c9d);
        assert_eq!(name(Ordered::ExpiryFoldedTotal { group_by: Vec::new(), keeps_erased: true }, Vec::new()), 0xc3f9_517a_0953_2779);
        assert_eq!(name(Ordered::KeptTotal { group_by: Vec::new() }, Vec::new()), 0x7856_ba70_d4aa_f2a4);
        assert_eq!(name(Ordered::ExpiryFoldedTotal { group_by: kind(), keeps_erased: false }, vec![int()]), 0xfbcf_d2ae_44d1_d3ad);
        assert_eq!(name(Ordered::ExpiryFoldedTotal { group_by: kind(), keeps_erased: true }, vec![int()]), 0x8103_19c2_4f64_6c16);
        assert_eq!(name(Ordered::KeptTotal { group_by: kind() }, vec![int(), price]), 0x8a81_2719_bb24_b3c2);
    }

    #[test]
    fn a_text_declaration_knows_the_names_of_other_builds_and_no_other_kind_has_any() {
        let text = projection(Kind::Text { column: "body".to_owned(), analyzer: Analyzer::Simple });
        let others = text.other_identities();
        assert!(!others.is_empty() && !others.contains(&text.identity()));
        for (version, tables) in rtdb_text::KNOWN_ANALYZERS {
            let named = text.identity_by(version, tables);
            assert!(named == text.identity() || others.contains(&named));
        }
        let other_column = projection(Kind::Text { column: "title".to_owned(), analyzer: Analyzer::Simple });
        assert!(other_column.other_identities().iter().all(|identity| !others.contains(identity)));
        assert!(projection(Kind::Ordered(Ordered::Rows { columns: vec!["body".to_owned()] })).other_identities().is_empty());
    }

    #[test]
    fn identity_changes_with_every_field_that_changes_entries_and_with_nothing_else() {
        let base = projection(Kind::Text { column: "body".to_owned(), analyzer: Analyzer::Simple });
        let other_analyzer = projection(Kind::Text { column: "body".to_owned(), analyzer: Analyzer::Standard });
        let filtered = Projection { filters: vec!["kind".to_owned()], ..base.clone() };
        assert_ne!(base.identity(), other_analyzer.identity());
        assert_ne!(base.identity(), filtered.identity());
        assert_eq!(base.identity(), base.clone().identity());
        assert!(projection(Kind::Ordered(Ordered::Rows { columns: Vec::new() })).validate().is_err());
    }
}
