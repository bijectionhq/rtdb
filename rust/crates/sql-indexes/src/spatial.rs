use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_format::{
    SystemColumn,
    derived::{IndexDeclaration, IndexSpec, KindId},
    ordered_index_key::KeyCodec,
    spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1},
};
use rtdb_geometry::GeometryWork;
use rtdb_index::{section::{IndexRead, SignedEntry}, spatial::{COVERING_GEOMETRY, GEOMETRY_RESIDUAL, covering_key}};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ScalarId};
use rtdb_query_scan::side_index::{IndexAnswer, IndexPopulation, IndexReader, PartitionReadContext, SideIndexPlugin};
use rtdb_value::{
    error::{Anomaly, Result}, id::{Iid, TableRef}, index_key::{KeyRange, ordered_place, prefix_range, split_instant, split_ordered_place, successor},
    numeric, time::TemporalBounds, value::Value,
};

use crate::common::{
    Candidates, capture, check_cancellation, claim, declarations, decode_fixed, encode_fixed,
    conjuncts, fixed_operand, invalid_claim, place_entries, posting_key, read_array, read_bytes,
    read_text, write_bytes,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
use spatial_step::{LiteralKind, OptionVerdict, PostingKind};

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
        if !spatial_step::encoding_name_length(name.len()) {
            return Err(Anomaly::from_code(crate::errors::spatial::INVALID_ENCODING, "Geometry encoding name is invalid"));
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

    /// The encoding that the options name, or the built-in one.
    fn encoding(&self, options: &BTreeMap<String, Value>) -> Result<String> {
        let mut encoding = TAGGED_WKB_V1.to_owned();
        for (option, value) in options {
            let name = match value {
                Value::Utf8(name) => Some(name),
                _ => None,
            };
            let registered = name.is_some_and(|name| self.encodings.contains(name));
            match (spatial_step::option_verdict(option == "encoding", name.is_some(), registered), name) {
                (OptionVerdict::Accepted, Some(name)) => encoding = name.clone(),
                (OptionVerdict::UnknownOption, _) => {
                    return Err(Anomaly::from_code(crate::errors::spatial::UNKNOWN_OPTION, format!("Unknown spatial index option: {option}")));
                }
                (OptionVerdict::UnknownEncoding, Some(name)) => {
                    return Err(Anomaly::from_code(crate::errors::spatial::UNKNOWN_ENCODING, format!("Unknown geometry encoding: {name}")));
                }
                (OptionVerdict::NotText, _) | (_, None) => {
                    return Err(Anomaly::from_code(crate::errors::spatial::INVALID_OPTION, "Spatial encoding option must be a string"));
                }
            }
        }
        Ok(encoding)
    }
}

impl IndexSpec for SpatialSpecCodec {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        let unnamed = columns.iter().any(String::is_empty);
        let reserved = columns.iter().any(|column| SystemColumn::is_reserved_name(column));
        if !spatial_step::geometry_column(columns.len(), unnamed, reserved) {
            return Err(Anomaly::from_code(crate::errors::spatial::INVALID_COLUMNS, "A spatial index requires one stored geometry column"));
        }
        SpatialSpec::validate_partition_columns(partition_columns)?;
        SpatialSpec { encoding: self.encoding(options)? }.encode()
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        let decoded = SpatialSpec::decode(spec)?;
        Ok(BTreeMap::from([("encoding".into(), decoded.encoding)]))
    }
}

#[derive(Clone, Debug, PartialEq)]
enum SpatialLiteral<B, T> {
    Binary(B),
    Text(T),
    Number(f64),
    Null,
}

type Operand = Fixed<SpatialLiteral<Vec<u8>, String>>;

impl<'a> SpatialLiteral<&'a [u8], &'a str> {
    fn from_value(value: &'a Value) -> Option<Self> {
        match value {
            Value::Binary(bytes) => Some(Self::Binary(bytes)),
            Value::Utf8(text) => Some(Self::Text(text)),
            Value::Null | Value::Undefined => Some(Self::Null),
            other => numeric::number(other).map(Self::Number),
        }
    }

    fn into_owned(self) -> SpatialLiteral<Vec<u8>, String> {
        match self {
            Self::Binary(bytes) => SpatialLiteral::Binary(bytes.to_vec()),
            Self::Text(text) => SpatialLiteral::Text(text.to_owned()),
            Self::Number(number) => SpatialLiteral::Number(number),
            Self::Null => SpatialLiteral::Null,
        }
    }
}

fn operand(expr: &Expr) -> Option<Operand> {
    fixed_operand(expr, |value| SpatialLiteral::from_value(value).map(SpatialLiteral::into_owned))
}

fn resolve<'a>(
    operand: &'a Operand, partition: &'a PartitionReadContext<'_>,
) -> Result<Option<SpatialLiteral<&'a [u8], &'a str>>> {
    Ok(match operand {
        Fixed::Literal(literal) => Some(match literal {
            SpatialLiteral::Binary(bytes) => SpatialLiteral::Binary(bytes.as_slice()),
            SpatialLiteral::Text(text) => SpatialLiteral::Text(text.as_str()),
            SpatialLiteral::Number(number) => SpatialLiteral::Number(*number),
            SpatialLiteral::Null => SpatialLiteral::Null,
        }),
        Fixed::Parameter(index) => SpatialLiteral::from_value(partition.parameters.get(*index)?),
    })
}

fn encode_operand(operand: &Operand, out: &mut Vec<u8>) {
    encode_fixed(operand, out, |literal, out| match literal {
        SpatialLiteral::Binary(bytes) => {
            out.push(spatial_step::literal_tag(LiteralKind::Binary));
            write_bytes(bytes, out);
        }
        SpatialLiteral::Text(text) => {
            out.push(spatial_step::literal_tag(LiteralKind::Text));
            write_bytes(text.as_bytes(), out);
        }
        SpatialLiteral::Number(number) => {
            out.push(spatial_step::literal_tag(LiteralKind::Number));
            out.extend_from_slice(&number.to_be_bytes());
        }
        SpatialLiteral::Null => out.push(spatial_step::literal_tag(LiteralKind::Null)),
    });
}

fn decode_operand(bytes: &mut &[u8]) -> Result<Operand> {
    decode_fixed(bytes, |bytes| {
        let [tag] = read_array::<1>(bytes)?;
        Ok(match spatial_step::literal_kind(tag).ok_or_else(invalid_claim)? {
            LiteralKind::Binary => SpatialLiteral::Binary(read_bytes(bytes)?.to_vec()),
            LiteralKind::Text => SpatialLiteral::Text(read_text(bytes)?),
            LiteralKind::Number => SpatialLiteral::Number(f64::from_be_bytes(read_array(bytes)?)),
            LiteralKind::Null => SpatialLiteral::Null,
        })
    })
}

/// The operands of a claimed spatial predicate, resolved at read time.
#[derive(Clone, Debug, PartialEq)]
struct SpatialClaimPayload {
    region: Operand,
    operation: Operand,
    radius: Option<Operand>,
}

impl SpatialClaimPayload {
    fn encode(&self) -> Vec<u8> {
        let mut out = vec![2];
        encode_operand(&self.region, &mut out);
        encode_operand(&self.operation, &mut out);
        if let Some(radius) = &self.radius {
            encode_operand(radius, &mut out);
        }
        out
    }

    fn decode(mut bytes: &[u8]) -> Result<Self> {
        if read_array::<1>(&mut bytes)? != [2] {
            return Err(invalid_claim());
        }
        let region = decode_operand(&mut bytes)?;
        let operation = decode_operand(&mut bytes)?;
        let radius = if spatial_step::read_whole(bytes.len()) { None } else { Some(decode_operand(&mut bytes)?) };
        if !spatial_step::read_whole(bytes.len()) {
            return Err(invalid_claim());
        }
        Ok(Self { region, operation, radius })
    }

    /// The payload of a `spatial_match(column, region, operation[, radius])` conjunct over `column`.
    fn of(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> Option<Self> {
        let Expr::Call { dispatch, args, .. } = expr else { return None; };
        if dispatch.scalar_id() != ScalarId::SpatialMatch {
            return None;
        }
        let names_radius = spatial_step::names_radius(args.len())?;
        let [Expr::Column { id, .. }, region, operation, rest @ ..] = args.as_slice() else { return None; };
        if context.column_name(*id) != Some(column) {
            return None;
        }
        Some(Self {
            region: operand(region)?,
            operation: operand(operation)?,
            radius: if names_radius { Some(operand(rest.first()?)?) } else { None },
        })
    }
}

pub struct SpatialClaimProvider;

impl ClaimProvider for SpatialClaimProvider {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in declarations(context, SPATIAL_KIND) {
            let Some(column) = declaration.columns.first() else { continue; };
            if let Some(payload) = conjuncts(context.predicates).find_map(|expr| SpatialClaimPayload::of(expr, column, context)) {
                claims.push(claim(declaration, ClaimShape::Narrow, 25, payload.encode()));
            }
        }
        claims
    }
}

pub struct SpatialReader;

/// Computes a conservative cover when the scalar can use one.
fn cover(
    payload: &SpatialClaimPayload, partition: &PartitionReadContext<'_>,
) -> Result<Option<Vec<rtdb_geometry::KeyRange>>> {
    let (Some(SpatialLiteral::Binary(region)), Some(SpatialLiteral::Text(operation))) =
        (resolve(&payload.region, partition)?, resolve(&payload.operation, partition)?)
    else { return Ok(None); };
    let Some(radius) = radius_of(payload, partition)? else { return Ok(None); };
    let Ok(predicate) = Predicate::parse(operation, radius, false) else { return Ok(None); };
    if !spatial_step::coverable(predicate.cover_predicate().is_some(), matches!(predicate, Predicate::Nearest { .. })) {
        return Ok(None);
    }
    Ok(region_cover(region, predicate, partition))
}

/// The radius of a claim, where null names none. None if its operand is no radius at all.
fn radius_of(payload: &SpatialClaimPayload, partition: &PartitionReadContext<'_>) -> Result<Option<Option<f64>>> {
    let Some(operand) = &payload.radius else { return Ok(Some(None)); };
    Ok(match resolve(operand, partition)? {
        Some(SpatialLiteral::Null) => Some(None),
        Some(SpatialLiteral::Number(number)) => Some(Some(number)),
        _ => None,
    })
}

/// The cover of `region` within the budget of one read. Without one the read visits every key.
fn region_cover(region: &[u8], predicate: Predicate, partition: &PartitionReadContext<'_>) -> Option<Vec<rtdb_geometry::KeyRange>> {
    let _work_reservation = partition.memory.try_reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let region = Location::decode(region, &mut work).ok()?;
    predicate.validate_region(&region).ok()?;
    let prepared = predicate.prepare_geometry(region.geometry, &mut work, |_, _| Ok(())).ok()?;
    predicate.cover(&prepared, &mut work).ok().flatten()
}

/// A contiguous key range per covered cell interval, followed by the residual prefix.
fn spatial_ranges<'cover>(
    place: &[u8], cover: Option<&'cover [rtdb_geometry::KeyRange]>,
) -> impl Iterator<Item = KeyRange> + use<'cover> {
    let prefix = ordered_place(place);
    let whole = cover.is_none().then(|| prefix_range(prefix.clone()));
    let residual = cover.is_some().then(|| prefix_range([prefix.as_slice(), &[GEOMETRY_RESIDUAL]].concat()));
    cover.into_iter().flatten().map(move |range| {
        let start = [prefix.as_slice(), &covering_key(range.start)].concat();
        let end = successor(&[prefix.as_slice(), &covering_key(range.end)].concat());
        (start, end)
    }).chain(whole).chain(residual)
}

/// The one range that holds every range of `cover` in the home place.
fn home_range(cover: Option<&[rtdb_geometry::KeyRange]>) -> KeyRange {
    spatial_ranges(b"", cover).fold(None::<KeyRange>, |hull, range| {
        Some(match hull {
            None => range,
            Some((lo, hi)) => (lo.min(range.0), hi.max(range.1)),
        })
    // The range without a cover holds every other, should there be none to hull.
    }).unwrap_or_else(|| prefix_range(ordered_place(b"")))
}

fn spatial_entries<'read, 'section>(
    read: &'read IndexRead<'section>,
    places: &'read [Vec<u8>],
    bounds: TemporalBounds,
    now: i64,
    seek_cover: Option<&'read [rtdb_geometry::KeyRange]>,
) -> impl Iterator<Item = &'section SignedEntry> + 'read {
    place_entries(read, places, bounds, now, move |place| spatial_ranges(place, seek_cover))
}

fn meets_cover(entry: &SignedEntry, partitions: usize, cover: Option<&[rtdb_geometry::KeyRange]>) -> Result<bool> {
    let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL spatial section key");
    let mut rest = posting_key(entry)?;
    for _ in 0..partitions { KeyCodec::decode_atom(&mut rest)?; }
    let (marker, posting) = rest.split_first().ok_or_else(corrupt)?;
    let (key, id) = match spatial_step::posting_kind(*marker, GEOMETRY_RESIDUAL, COVERING_GEOMETRY) {
        PostingKind::Residual => (None, posting),
        PostingKind::Covering => {
            let (key, id) = split_instant(posting).ok_or_else(corrupt)?;
            (Some(key), id)
        }
        PostingKind::Corrupt => return Err(corrupt()),
    };
    let (_, rest) = split_ordered_place(id).ok_or_else(corrupt)?;
    if !spatial_step::read_whole(rest.len()) { return Err(corrupt()); }
    Ok(key.is_none_or(|key| cover.is_none_or(|ranges| rtdb_geometry::holds_key(ranges, key))))
}

fn nominate(
    entry: &SignedEntry, population: IndexPopulation, partitions: usize,
    cover: Option<&[rtdb_geometry::KeyRange]>, candidates: &mut Candidates,
) -> Result<()> {
    let iid = Iid(entry.version.iid);
    if population.may_contain(iid) {
        candidates.insert_if(iid, || meets_cover(entry, partitions, cover))?;
    }
    Ok(())
}

#[async_trait]
impl IndexReader for SpatialReader {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<IndexAnswer> {
        if !matches!(claim.shape, ClaimShape::Narrow) {
            return Err(Anomaly::from_code(crate::errors::INVALID_CLAIM, "Spatial claims only narrow candidates"));
        }
        let payload = SpatialClaimPayload::decode(&claim.payload)?;
        check_cancellation(partition)?;
        let cover = cover(&payload, partition)?;
        let partitions = declaration.partition_columns.len();
        // Partition values precede the geometry key. A spatial predicate alone cannot bind those prefixes.
        let (seek_cover, filter_cover) = if spatial_step::seeks_cover(partitions) { (cover.as_deref(), None) } else { (None, cover.as_deref()) };
        let home_range = home_range(seek_cover);
        let held = capture(partition, declaration, 0, &home_range).await?;
        let read = held.read();
        let mut candidates = Candidates::new(partition.memory)?;
        for entry in spatial_entries(&read, held.places(), partition.bounds, partition.index_clock(), seek_cover) {
            check_cancellation(partition)?;
            nominate(entry, partition.population, partitions, filter_cover, &mut candidates)?;
        }
        candidates.finish()
    }
}

pub fn spatial_plugin() -> SideIndexPlugin {
    spatial_plugin_with_encodings(GeometryEncodings::default())
}

pub fn spatial_plugin_with_encodings(encodings: GeometryEncodings) -> SideIndexPlugin {
    SideIndexPlugin {
        spec: Arc::new(SpatialSpecCodec::new(encodings)),
        claims: Arc::new(SpatialClaimProvider),
        reader: Arc::new(SpatialReader),
    }
}

/// Returns the row-local spatial scalar definitions registered into [`rtdb_lang::FunctionCatalog`]
/// at host assembly (Pass K §2, K-14).
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::spatial::defs()
        .into_iter()
        .filter(|def| {
            spatial_step::registered_scalar(
                def.id == rtdb_lang::ScalarId::SpatialMatch, def.id == rtdb_lang::ScalarId::SpatialDistance,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_plan::ParameterIndex;

    #[test]
    fn signed_spatial_candidates_match_inclusive_cover_and_keep_residual_rows() {
        use rtdb_format::ordered_index_key::AtomRef;
        use rtdb_index::{projection::VersionId, section::{Sign, Summary, ValidSlice}};
        use rtdb_value::index_key::ordered_bytes;

        let version = VersionId { iid: [7; 16], system_from: 10, version: 0, ordinal: 1 };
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
        let east = rtdb_geometry::spatial_index::point_key(&[180.0, 12.5], None).unwrap();
        let west = rtdb_geometry::spatial_index::point_key(&[-180.0, 12.5], None).unwrap();
        let seam = [rtdb_geometry::KeyRange { start: east, end: east }];
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut candidates = Candidates::new(&memory).unwrap();
        let iid = Iid(version.iid);
        let outside = IndexPopulation::Residual(Some((Iid([8; 16]), Iid([9; 16]))));
        let inside = IndexPopulation::Residual(Some((iid, iid)));
        nominate(&posting(&[GEOMETRY_RESIDUAL]), outside, 1, Some(&seam), &mut candidates).unwrap();
        nominate(&posting(&covering_key(5)), inside, 1, Some(&seam), &mut candidates).unwrap();
        assert!(!candidates.contains(iid));
        nominate(&posting(&covering_key(west)), inside, 1, Some(&seam), &mut candidates).unwrap();
        assert!(candidates.contains(iid));
        let charged = memory.used_bytes();
        nominate(&posting(&[2]), inside, 1, Some(&seam), &mut candidates).unwrap();
        assert_eq!(memory.used_bytes(), charged);
        nominate(&posting(&[GEOMETRY_RESIDUAL]), inside, 1, Some(&seam), &mut candidates).unwrap();
        let IndexAnswer::Candidates(ids) = candidates.finish().unwrap() else { panic!("expected spatial candidates") };
        assert_eq!(ids.len(), 1);
        let sparse = [cover[0], rtdb_geometry::KeyRange { start: 17, end: 17 }];
        for key in [4, 5, 15, 16, 17, 18] {
            assert_eq!(meets_cover(&posting(&covering_key(key)), 1, Some(&sparse)).unwrap(),
                matches!(key, 5 | 15 | 17));
        }
    }

    #[test]
    fn spatial_cover_seeks_only_covered_cells_and_residuals() {
        use rtdb_index::{projection::VersionId, section::{EraseMask, Section, Sign, Summary, ValidSlice}};
        use rtdb_value::index_key::ordered_bytes;

        let posting = |place: &[u8], iid, cell: Option<i64>| {
            let version = VersionId { iid: [iid; 16], system_from: 10, version: 0, ordinal: 1 };
            let mut key = ordered_place(place);
            match cell {
                Some(cell) => key.extend_from_slice(&covering_key(cell)),
                None => key.push(GEOMETRY_RESIDUAL),
            }
            ordered_bytes(&version.iid, &mut key);
            version.encode(&mut key);
            ValidSlice { from: 0, to: 50 }.append(&mut key);
            SignedEntry { key, version, at: 1, time: 10, sign: Sign::Plus, payload: i64::MAX.to_be_bytes().to_vec(), summary: Summary::default() }
        };
        let sections = [Section::new(vec![
            posting(b"east", 1, Some(i64::MIN)),
            posting(b"east", 2, Some(-2)),
            posting(b"east", 3, Some(2)),
            posting(b"east", 4, Some(3)),
            posting(b"east", 5, Some(i64::MAX)),
            posting(b"east", 6, None),
            posting(b"west", 7, Some(1)),
            posting(b"west", 8, None),
            posting(b"other", 9, Some(-1)),
        ])];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 1, &mask);
        let places = [b"east".to_vec(), b"west".to_vec()];
        let cover = [
            rtdb_geometry::KeyRange { start: -2, end: 2 },
            rtdb_geometry::KeyRange { start: i64::MAX, end: i64::MAX },
        ];
        let visited = |cover: Option<&[rtdb_geometry::KeyRange]>| spatial_entries(&read, &places, TemporalBounds::default(), 10, cover)
            .map(|entry| entry.version.iid[0]).collect::<Vec<_>>();
        assert_eq!(visited(Some(&cover)), [2, 3, 5, 6, 7, 8]);
        assert_eq!(visited(Some(&[])), [6, 8]);
        assert_eq!(visited(None), [1, 2, 3, 4, 5, 6, 7, 8]);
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
    fn spatial_ddl_refuses_reserved_geometry_and_invalid_partitions() {
        let codec = SpatialSpecCodec::default();
        let table = TableRef::new("public", "places");
        let options = BTreeMap::new();
        let validate = |column: &str, partitions: &[String]| {
            codec.validate(&table, "places_geo", &[column.into()], partitions, &options)
        };

        assert_eq!(validate("_id", &[]).unwrap_err().code, crate::errors::spatial::INVALID_COLUMNS);
        assert_eq!(validate("_system_time", &[]).unwrap_err().code, crate::errors::spatial::INVALID_COLUMNS);
        let max: Vec<_> = (0..16).map(|i| format!("label{i}")).collect();
        assert!(validate("geom", &max).is_ok());
        for partitions in [
            vec!["region".into(), "region".into()],
            vec!["_id".into()],
            vec!["_valid_from".into()],
            (0..17).map(|i| format!("label{i}")).collect(),
        ] {
            assert_eq!(
                validate("geom", &partitions).unwrap_err().code,
                rtdb_format::errors::INVALID_SPATIAL_PARTITION,
            );
        }
    }

    #[test]
    fn spatial_claim_payloads_round_trip_literals_parameters_and_an_optional_radius() {
        let within = SpatialClaimPayload {
            region: Fixed::Literal(SpatialLiteral::Binary(vec![0, 1, 2])),
            operation: Fixed::Literal(SpatialLiteral::Text("within_distance".into())),
            radius: Some(Fixed::Parameter(ParameterIndex(3))),
        };
        assert_eq!(SpatialClaimPayload::decode(&within.encode()).unwrap(), within);
        let intersects = SpatialClaimPayload {
            region: Fixed::Parameter(ParameterIndex(0)),
            operation: Fixed::Literal(SpatialLiteral::Text("intersects".into())),
            radius: None,
        };
        assert_eq!(SpatialClaimPayload::decode(&intersects.encode()).unwrap(), intersects);
        assert!(SpatialClaimPayload::decode(&[]).is_err());
        assert!(SpatialClaimPayload::decode(&[1, 9]).is_err());
    }
}

#[cfg(test)]
mod geometry_tests;
