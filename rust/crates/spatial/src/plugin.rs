use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    cow_tree::ResidencyPageReader,
    derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
};
use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern};
use rtdb_geometry::GeometryWork;
use rtdb_lang::spatial::{Location, Predicate, WORK_BYTES, WORK_STEPS};
use rtdb_plan::{AccessClaim, BinaryOp, ClaimContext, ClaimProvider, ClaimShape, Expr, ParameterIndex, ScalarId};
use rtdb_query_scan::side_index::{Decline, IndexAnswer, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_query_scan::CandidateIids;
use rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, id::{Iid, TableRef}, numeric, time::EventOp, value::Value};

use crate::postings::{self, Keys, SpatialReceipt};

pub const SPATIAL_KIND: KindId = KindId::literal("spatial");
pub const SPATIAL_FORMAT: FormatGeneration = FormatGeneration::new(postings::FORMAT_VERSION).unwrap();
pub const TAGGED_WKB_V1: &str = "tagged-wkb-v1";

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialSpec {
    pub encoding: String,
}

impl SpatialSpec {
    pub fn encode(&self) -> Vec<u8> {
        let bytes = self.encoding.as_bytes();
        let mut out = Vec::with_capacity(2 + bytes.len());
        out.push(1);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 2 || bytes[0] != 1 {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed spatial index specification"));
        }
        let len = usize::from(bytes[1]);
        if bytes.len() != 2 + len {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Truncated spatial encoding specification"));
        }
        let encoding = std::str::from_utf8(&bytes[2..])
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_SPEC, "Spatial encoding is not UTF-8"))?
            .to_owned();
        Ok(Self { encoding })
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

fn declined(decline: Decline) -> Result<ReadOutcome> {
    Ok(ReadOutcome::Decline(decline))
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::CANCELLED, "Spatial index read cancelled")
}

#[async_trait]
impl IndexReader for SpatialReader {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    /// Answers the iids whose location has a posting key in the region's cover: a superset of the rows the claimed
    /// `spatial_match` is true for. Declines whenever the exact route could answer differently: operands the kernel
    /// refuses or nulls, a predicate with no cover, an owner holding a refused location, an uncovered owner, or a
    /// live row the kernel refuses.
    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let _spec = SpatialSpec::decode(&declaration.spec)?;
        let payload = SpatialClaimPayload::decode(&claim.payload)?;
        let Some(column) = declaration.columns.first() else { return declined(Decline::NotCovered) };
        let (Value::Binary(region), Value::Utf8(operation)) =
            (payload.region.resolve(partition)?, payload.operation.resolve(partition)?)
        else {
            return declined(Decline::NotCovered);
        };
        let radius = match &payload.radius {
            None => None,
            Some(radius) => match radius.resolve(partition)? {
                Value::Null | Value::Undefined => None,
                value => match numeric::number(value).filter(|radius| radius.is_finite() && *radius >= 0.0) {
                    Some(radius) => Some(radius),
                    None => return declined(Decline::NotCovered),
                },
            },
        };
        let Ok(predicate) = Predicate::parse(operation, radius, false) else { return declined(Decline::NotCovered) };
        if matches!(predicate, Predicate::Nearest { .. }) {
            return declined(Decline::NotCovered);
        }
        let Some(work_reservation) = partition.memory.try_reserve(WORK_BYTES) else {
            return declined(Decline::OverBudget);
        };
        // The region's cover, computed and its geometry work released before any read.
        let ranges = {
            let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
            let Ok(region) = Location::decode(region, &mut work) else { return declined(Decline::NotCovered) };
            if predicate.validate_region(&region).is_err() {
                return declined(Decline::NotCovered);
            }
            let Ok(prepared) = predicate.prepare_geometry(region.geometry, &mut work, |_, _| Ok(())) else {
                return declined(Decline::NotCovered);
            };
            let Ok(Some(ranges)) = predicate.cover(&prepared, &mut work) else { return declined(Decline::NotCovered) };
            ranges
        };
        drop(work_reservation);

        if partition.snapshot().trie_catalog().fork_capped() {
            return declined(Decline::NotCovered);
        }
        let Some(table_entry) = partition.snapshot().table_catalog().entry(&declaration.table) else {
            return declined(Decline::NotCovered);
        };
        let expected_digest = postings::spec_digest(&declaration.table, column, &declaration.spec);
        let tries = partition.snapshot().trie_catalog().current_tries(&declaration.table);
        let mut owners = Vec::with_capacity(tries.len());
        for trie in tries {
            let resolved_view = trie.owner_view();
            let Some(record) = trie.artefacts.iter().find(|record| {
                record.kind() == SPATIAL_KIND.as_str()
                    && record.typed_format_generation() == Some(SPATIAL_FORMAT)
                    && record.definition_version() == declaration.generation as i64
                    && record.typed_owner_view() == resolved_view
            }) else {
                return declined(Decline::NotCovered);
            };
            let object = trie.artefact_key(&table_entry.slug, record)?;
            let receipt = match SpatialReceipt::decode(record.stats()) {
                Ok(receipt) if receipt.spec_digest == expected_digest => receipt,
                _ => return declined(Decline::corrupt(&object)),
            };
            if receipt.refused > 0 {
                return declined(Decline::NotCovered);
            }
            owners.push((object, receipt));
        }

        let mut candidates: BTreeSet<Iid> = BTreeSet::new();
        let mut charge = partition.memory.reserve(0)?;
        let mut add = |iid| {
            let allocation = Arc::get_mut(&mut charge).expect("the reader owns the candidate reservation");
            if !candidates.contains(&iid) {
                allocation.grow_to(allocation.bytes().saturating_add(64))?;
                candidates.insert(iid);
            }
            Ok::<_, Anomaly>(())
        };
        for (object, receipt) in owners {
            if partition.cancellation.is_cancelled() {
                return Err(cancelled());
            }
            let Some(root) = &receipt.root else { continue };
            let pages = ResidencyPageReader::new(Arc::clone(partition.storage), object.clone());
            for range in &ranges {
                let collect = postings::visit(&pages, root, *range, partition.memory, |posting| {
                    if partition.cancellation.is_cancelled() {
                        return Err(cancelled());
                    }
                    if posting.meets(partition.bounds) {
                        add(posting.iid)?;
                    }
                    Ok(())
                }).await;
                if let Err(error) = collect {
                    return declined(Decline::of_read_error(&object, error)?);
                }
            }
        }

        // Cover live segments in the captured snapshot.
        for segment in partition.snapshot().iter_segments(&declaration.table) {
            for (batch, start) in segment.batches_from(0) {
                for offset in start..batch.len() {
                    if offset % 128 == 0 && partition.cancellation.is_cancelled() {
                        return Err(cancelled());
                    }
                    let event = batch.view().borrow_event(offset)?;
                    let header = event.header();
                    if header.op != EventOp::Put
                        || header.valid_time.lower().0 >= partition.bounds.valid_time.upper().0
                        || header.valid_time.upper().0 <= partition.bounds.valid_time.lower().0
                        || header.system_from.0 >= partition.bounds.system_time.upper().0
                    {
                        continue;
                    }
                    match postings::event_keys(&event, column)? {
                        Keys::Null => {}
                        Keys::Refused => return declined(Decline::NotCovered),
                        Keys::Covering(keys) => {
                            if postings::covered(&keys, &ranges) && add(header.iid).is_err() {
                                return declined(Decline::OverBudget);
                            }
                        }
                    }
                }
            }
        }
        match CandidateIids::from_set(candidates, partition.memory) {
            Ok(candidates) => Ok(ReadOutcome::Answer(IndexAnswer::Candidates(candidates))),
            Err(error) if error.kind == Kind::Busy(BusyKind::ResourceExhausted) => declined(Decline::OverBudget),
            Err(error) => Err(error),
        }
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
