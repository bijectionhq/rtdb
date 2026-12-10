use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    index::sql::captured_sections,
    derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
};
use rtdb_format::{
    derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern},
    ordered_index_key::KeyCodec,
    spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1},
};
use rtdb_geometry::GeometryWork;
use rtdb_typed::{
    derive::sliced_entry_key,
    index::{
        section::{ScanDirection, SignedEntry},
        spatial::{COVERING_GEOMETRY, GEOMETRY_RESIDUAL, Location, Predicate, WORK_BYTES, WORK_STEPS},
    },
};
use rtdb_plan::{AccessClaim, BinaryOp, ClaimContext, ClaimProvider, ClaimShape, Expr, ParameterIndex, ScalarId};
use rtdb_query_scan::side_index::{IndexAnswer, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_query_scan::CandidateIids;
use rtdb_value::{
    error::{Anomaly, Result}, id::{Iid, TableRef}, index_key::{ordered_place, prefix_range, split_ordered_place},
    numeric, value::Value,
};

use crate::postings;

pub const SPATIAL_FORMAT: FormatGeneration = FormatGeneration::new(postings::FORMAT_VERSION).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: SPATIAL_KIND,
    format: SPATIAL_FORMAT,
    owner: OwnerPolicy::Trie,
};

/// Passive registry of named geometry encodings; `tagged-wkb-v1` is built in and application encodings register via Pass A.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeometryEncodings {
    names: BTreeSet<String>,
}

impl Default for GeometryEncodings {
    fn default() -> Self {
        Self { names: BTreeSet::from([TAGGED_WKB_V1.to_owned()]) }
    }
}

impl GeometryEncodings {
    pub fn contains(&self, name: &str) -> bool { self.names.contains(name) }

    pub fn register(&mut self, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        if name.is_empty() || name.len() > 128 {
            return Err(Anomaly::from_code(crate::errors::INVALID_ENCODING, "Geometry encoding name is invalid"));
        }
        self.names.insert(name);
        Ok(())
    }
}

pub struct SpatialSpecCodec {
    encodings: GeometryEncodings,
}

impl Default for SpatialSpecCodec {
    fn default() -> Self { Self { encodings: GeometryEncodings::default() } }
}

impl SpatialSpecCodec {
    pub fn new(encodings: GeometryEncodings) -> Self { Self { encodings } }
}

impl IndexSpec for SpatialSpecCodec {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        _partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if columns.len() != 1 {
            return Err(Anomaly::from_code(crate::errors::INVALID_COLUMNS, "A spatial index requires one geometry column"));
        }
        let mut encoding = TAGGED_WKB_V1.to_owned();
        for (key, value) in options {
            match key.as_str() {
                "encoding" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::from_code(crate::errors::INVALID_OPTION, "Spatial encoding option must be a string"));
                    };
                    if !self.encodings.contains(name) {
                        return Err(Anomaly::from_code(crate::errors::UNKNOWN_ENCODING, format!("Unknown geometry encoding: {name}")));
                    }
                    encoding = name.clone();
                }
                unknown => {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_OPTION, format!("Unknown spatial index option: {unknown}")));
                }
            }
        }
        Ok(SpatialSpec { encoding }.encode())
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        let decoded = SpatialSpec::decode(spec)?;
        Ok(BTreeMap::from([("encoding".into(), decoded.encoding)]))
    }
}

/// One operand of the claimed `spatial_match(column, region, operation[, radius])`: a literal or a bound parameter.
#[derive(Clone, Debug, PartialEq)]
pub enum ClaimOperand {
    Literal(Value),
    Parameter(ParameterIndex),
}

/// The operands a spatial claim carries, resolved against the read's parameters at read time.
#[derive(Clone, Debug, PartialEq)]
pub struct SpatialClaimPayload {
    pub region: ClaimOperand,
    pub operation: ClaimOperand,
    pub radius: Option<ClaimOperand>,
}

fn invalid_payload() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_CLAIM, "Malformed spatial claim payload")
}

impl ClaimOperand {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Literal(value @ (Value::Binary(_) | Value::Utf8(_) | Value::Null)) => Some(Self::Literal(value.clone())),
            Expr::Literal(value) => numeric::number(value).map(|number| Self::Literal(Value::F64(number))),
            Expr::Parameter { index, .. } => Some(Self::Parameter(ParameterIndex(*index))),
            _ => None,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let mut tagged = |tag: u8, bytes: &[u8]| {
            out.push(tag);
            out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(bytes);
        };
        match self {
            Self::Literal(Value::Binary(bytes)) => tagged(0, bytes),
            Self::Literal(Value::Utf8(text)) => tagged(1, text.as_bytes()),
            Self::Literal(Value::F64(number)) => tagged(2, &number.to_be_bytes()),
            Self::Literal(_) => tagged(3, &[]),
            Self::Parameter(index) => tagged(4, &(index.0 as u64).to_be_bytes()),
        }
    }

    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        if bytes.len() < 5 {
            return Err(invalid_payload());
        }
        let tag = bytes[0];
        let len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
        let body = bytes.get(5..5 + len).ok_or_else(invalid_payload)?;
        *bytes = &bytes[5 + len..];
        Ok(match (tag, body.len()) {
            (0, _) => Self::Literal(Value::Binary(body.to_vec())),
            (1, _) => Self::Literal(Value::Utf8(std::str::from_utf8(body).map_err(|_| invalid_payload())?.to_owned())),
            (2, 8) => Self::Literal(Value::F64(f64::from_be_bytes(body.try_into().unwrap()))),
            (3, 0) => Self::Literal(Value::Null),
            (4, 8) => Self::Parameter(ParameterIndex(u64::from_be_bytes(body.try_into().unwrap()) as usize)),
            _ => return Err(invalid_payload()),
        })
    }

    fn resolve<'a>(&'a self, partition: &'a PartitionReadContext<'_>) -> Result<&'a Value> {
        match self {
            Self::Literal(value) => Ok(value),
            Self::Parameter(index) => partition.parameters.get(*index),
        }
    }
}

impl SpatialClaimPayload {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![1];
        self.region.encode(&mut out);
        self.operation.encode(&mut out);
        if let Some(radius) = &self.radius {
            radius.encode(&mut out);
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((&1, mut rest)) = bytes.split_first() else { return Err(invalid_payload()) };
        let region = ClaimOperand::decode(&mut rest)?;
        let operation = ClaimOperand::decode(&mut rest)?;
        let radius = if rest.is_empty() { None } else { Some(ClaimOperand::decode(&mut rest)?) };
        if !rest.is_empty() {
            return Err(invalid_payload());
        }
        Ok(Self { region, operation, radius })
    }

    /// The payload of a `spatial_match(column, region, operation[, radius])` conjunct over `column`.
    fn of(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> Option<Self> {
        match expr {
            Expr::Binary { op: BinaryOp::And, left, right } => {
                Self::of(left, column, context).or_else(|| Self::of(right, column, context))
            }
            Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == ScalarId::SpatialMatch => {
                let (Expr::Column { id, .. }, region, operation, radius) = (match args.as_slice() {
                    [value, region, operation] => (value, region, operation, None),
                    [value, region, operation, radius] => (value, region, operation, Some(radius)),
                    _ => return None,
                }) else {
                    return None;
                };
                if context.column_name(*id) != Some(column) {
                    return None;
                }
                Some(Self {
                    region: ClaimOperand::of(region)?,
                    operation: ClaimOperand::of(operation)?,
                    radius: match radius {
                        None => None,
                        Some(radius) => Some(ClaimOperand::of(radius)?),
                    },
                })
            }
            _ => None,
        }
    }
}

pub struct SpatialClaimProvider;

impl ClaimProvider for SpatialClaimProvider {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in context.declarations {
            if declaration.kind != SPATIAL_KIND || declaration.table != context.table.name.table {
                continue;
            }
            let Some(column) = declaration.columns.first() else { continue; };
            if let Some(payload) = context.predicates.iter().find_map(|predicate| SpatialClaimPayload::of(predicate, column, context)) {
                claims.push(AccessClaim {
                    kind: SPATIAL_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 25,
                    payload: payload.encode(),
                });
            }
        }
        claims
    }
}

pub struct SpatialReader;

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::CANCELLED, "Spatial index read cancelled")
}

/// Computes a conservative cover when the scalar can use one.
fn cover(
    payload: &SpatialClaimPayload, partition: &PartitionReadContext<'_>,
) -> Result<Option<Vec<rtdb_geometry::KeyRange>>> {
    let (Value::Binary(region), Value::Utf8(operation)) =
        (payload.region.resolve(partition)?, payload.operation.resolve(partition)?)
    else { return Ok(None); };
    let radius = match payload.radius.as_ref().map(|operand| operand.resolve(partition)).transpose()? {
        None | Some(Value::Null | Value::Undefined) => None,
        Some(value) => {
            let Some(number) = numeric::number(value) else { return Ok(None); };
            Some(number)
        }
    };
    let Ok(predicate) = Predicate::parse(operation, radius, false) else { return Ok(None); };
    if predicate.cover_predicate().is_none() || matches!(predicate, Predicate::Nearest { .. }) {
        return Ok(None);
    }
    let Some(_work_reservation) = partition.memory.try_reserve(WORK_BYTES) else { return Ok(None); };
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let Ok(region) = Location::decode(region, &mut work) else { return Ok(None); };
    if predicate.validate_region(&region).is_err() { return Ok(None); }
    let Ok(prepared) = predicate.prepare_geometry(region.geometry, &mut work, |_, _| Ok(())) else {
        return Ok(None);
    };
    Ok(predicate.cover(&prepared, &mut work).ok().flatten())
}

fn meets_cover(entry: &SignedEntry, partitions: usize, cover: Option<&[rtdb_geometry::KeyRange]>) -> Result<bool> {
    let corrupt = || Anomaly::from_code(rtdb_typed::errors::CORRUPT_SECTION, "Invalid SQL spatial section key");
    let (_, mut rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place).ok_or_else(corrupt)?;
    for _ in 0..partitions { KeyCodec::decode_atom(&mut rest)?; }
    match rest.split_first().ok_or_else(corrupt)? {
        (&GEOMETRY_RESIDUAL, id) => {
            let (_, rest) = split_ordered_place(id).ok_or_else(corrupt)?;
            if !rest.is_empty() { return Err(corrupt()); }
            Ok(true)
        }
        (&COVERING_GEOMETRY, posting) => {
            let (key, id) = posting.split_first_chunk::<8>().ok_or_else(corrupt)?;
            let (_, rest) = split_ordered_place(id).ok_or_else(corrupt)?;
            if !rest.is_empty() { return Err(corrupt()); }
            let key = (u64::from_be_bytes(*key) ^ (1 << 63)) as i64;
            Ok(cover.is_none_or(|ranges| ranges.iter().any(|range| range.start <= key && key <= range.end)))
        }
        _ => Err(corrupt()),
    }
}

#[async_trait]
impl IndexReader for SpatialReader {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let payload = SpatialClaimPayload::decode(&claim.payload)?;
        if partition.cancellation.is_cancelled() { return Err(cancelled()); }
        let cover = cover(&payload, partition)?;
        let range = prefix_range(ordered_place(b""));
        let held = captured_sections(
            partition.partition.read(), partition.storage, partition.memory, declaration, 0, &range,
        ).await?;
        let read = held.read();
        let now = partition.partition.read().cut().system_time.0;
        let mut candidates = BTreeSet::new();
        let mut charge = partition.memory.reserve(0)?;
        let allocation = Arc::get_mut(&mut charge).expect("the reader owns the candidate reservation");
        for entry in read.entries_bitemporal(&range, ScanDirection::Forward, partition.bounds, now) {
            if partition.cancellation.is_cancelled() { return Err(cancelled()); }
            let iid = Iid(entry.version.iid);
            if !candidates.contains(&iid) && meets_cover(entry, declaration.partition_columns.len(), cover.as_deref())? {
                allocation.grow_to(allocation.bytes().saturating_add(64))?;
                candidates.insert(iid);
            }
        }
        Ok(ReadOutcome::Answer(IndexAnswer::Candidates(CandidateIids::from_set(candidates, partition.memory)?)))
    }
}

pub struct SpatialDerivedBuilder;

#[async_trait]
impl DerivedBuilder for SpatialDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_DECLARATION, "Spatial builder requires an index declaration")
        })?;
        let _spec = SpatialSpec::decode(&declaration.spec)?;
        let column = declaration.columns.first().ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_COLUMNS, "A spatial index requires one geometry column")
        })?;
        let (bytes, receipt) =
            postings::build(&declaration.table, column, &declaration.spec, &owner.pages, &owner.memory, cancellation).await?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: receipt.encode() })
    }
}

pub fn spatial_plugin() -> SideIndexPlugin {
    spatial_plugin_with_encodings(GeometryEncodings::default())
}

pub fn spatial_plugin_with_encodings(encodings: GeometryEncodings) -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(SpatialSpecCodec::new(encodings)),
        claims: Arc::new(SpatialClaimProvider),
        reader: Arc::new(SpatialReader),
        builder: Arc::new(SpatialDerivedBuilder),
    }
}

/// Returns the row-local spatial scalar definitions registered into [`rtdb_lang::FunctionCatalog`]
/// at host assembly (Pass K §2, K-14).
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::spatial::defs()
        .into_iter()
        .filter(|def| {
            matches!(
                def.id,
                rtdb_lang::ScalarId::SpatialMatch | rtdb_lang::ScalarId::SpatialDistance
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_spatial_candidates_match_inclusive_cover_and_keep_residual_rows() {
        use rtdb_format::ordered_index_key::AtomRef;
        use rtdb_typed::index::{
            projection::VersionId,
            section::{Sign, Summary, ValidSlice},
            spatial::covering_key,
        };
        use rtdb_value::index_key::ordered_bytes;

        let version = VersionId { iid: [7; 16], system_from: 10, ordinal: 1 };
        let posting = |body: &[u8]| {
            let mut key = ordered_place(b"");
            KeyCodec::encode_atom(AtomRef::Text("east"), &mut key);
            key.extend_from_slice(body);
            ordered_bytes(&version.iid, &mut key);
            version.encode(&mut key);
            ValidSlice { from: 0, to: 50 }.append(&mut key);
            SignedEntry { key, version, at: 1, time: 10, sign: Sign::Plus, payload: vec![], summary: Summary::default() }
        };
        let cover = [rtdb_geometry::KeyRange { start: 5, end: 15 }];
        assert!(meets_cover(&posting(&covering_key(5)), 1, Some(&cover)).unwrap());
        assert!(meets_cover(&posting(&covering_key(15)), 1, Some(&cover)).unwrap());
        assert!(!meets_cover(&posting(&covering_key(16)), 1, Some(&cover)).unwrap());
        assert!(meets_cover(&posting(&covering_key(16)), 1, None).unwrap());
        assert!(meets_cover(&posting(&[GEOMETRY_RESIDUAL]), 1, Some(&[])).unwrap());
        assert!(meets_cover(&posting(&[2]), 1, None).is_err());
    }

    #[test]
    fn spatial_spec_codec_accepts_tagged_wkb_and_rejects_unknown_encoding() {
        let codec = SpatialSpecCodec::default();
        let table = TableRef::new("public", "places");
        let bytes = codec.validate(&table, "places_geo", &["geom".into()], &[], &BTreeMap::new()).unwrap();
        assert_eq!(codec.render(&bytes).unwrap().get("encoding").map(String::as_str), Some(TAGGED_WKB_V1));
        let bad = BTreeMap::from([("encoding".into(), Value::Utf8("unknown-encoding".into()))]);
        assert!(codec.validate(&table, "places_geo", &["geom".into()], &[], &bad).is_err());
    }

    #[test]
    fn spatial_claim_payloads_round_trip_literals_parameters_and_an_optional_radius() {
        let within = SpatialClaimPayload {
            region: ClaimOperand::Literal(Value::Binary(vec![0, 1, 2])),
            operation: ClaimOperand::Literal(Value::Utf8("within_distance".into())),
            radius: Some(ClaimOperand::Parameter(ParameterIndex(3))),
        };
        assert_eq!(SpatialClaimPayload::decode(&within.encode()).unwrap(), within);
        let intersects = SpatialClaimPayload {
            region: ClaimOperand::Parameter(ParameterIndex(0)),
            operation: ClaimOperand::Literal(Value::Utf8("intersects".into())),
            radius: None,
        };
        assert_eq!(SpatialClaimPayload::decode(&intersects.encode()).unwrap(), intersects);
        assert!(SpatialClaimPayload::decode(&[]).is_err());
        assert!(SpatialClaimPayload::decode(&[1, 9]).is_err());
    }
}
