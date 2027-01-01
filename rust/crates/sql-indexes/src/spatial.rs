use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format_keys::{ordered_index_key::{Atom, AtomRef, KeyCodec}, spatial_index_spec::{SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1}};
use rtdb_schema_vocab::{SystemColumn, index_declaration::{IndexDeclaration, IndexSpec, KindId}};
use rtdb_geometry::GeometryWork;
use rtdb_lang::functions::spatial::GeometryInput;
use rtdb_index::{section::{IndexRead, SignedEntry}, spatial::{COVERING_GEOMETRY, GEOMETRY_RESIDUAL, covering_key}};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS, decode_location, geometry_error, parse_predicate, prepare_geometry};
use rtdb_plan::{AccessClaim, BinaryOp, BoundParameters, ClaimContext, ClaimProvider, ClaimShape, Expr, Fixed, ScalarId};
use rtdb_plan::index_read::{IndexAnswer, IndexPopulation, IndexReader, PartitionReadContext, SideIndexPlugin};
use rtdb_storage_encoding::{
    id::Iid,
    index_key::{KeyRange, ordered_component, prefix_range, skip_ordered_field, split_ordered_component_cow, split_wide_field, successor},
};
use {rtdb_value::{
    error::{Anomaly, Result},
    time::TemporalBounds,
}, rtdb_storage_encoding::{
    id::TableRef,
    signed_word::split_instant,
    numeric,
    spatial_geometry::SpatialValue,
    value::Value,
}};

use crate::common::{
    Candidates, capture, check_cancellation, claim, declarations, decode_fixed, encode_fixed,
    conjuncts, fixed_operand, invalid_claim, is_column, ordered_shape, place_entries, posting_key, read_array, read_bytes,
    read_text, write_bytes,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
mod nearest;
use spatial_step::{ConstructorKind, LiteralKind, OptionVerdict, PostingKind, RadiusKind, Reach, UnreadCover};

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
            encoding = self.named_encoding(option, utf8(value))?;
        }
        Ok(encoding)
    }

    fn named_encoding(&self, option: &str, name: Option<&str>) -> Result<String> {
        use crate::errors::spatial::{INVALID_OPTION, UNKNOWN_ENCODING, UNKNOWN_OPTION};
        let registered = name.is_some_and(|name| self.encodings.contains(name));
        match spatial_step::option_verdict(option == "encoding", name, registered) {
            OptionVerdict::Accepted(name) => Ok(name.to_owned()),
            OptionVerdict::UnknownOption => Err(Anomaly::from_code(UNKNOWN_OPTION, format!("Unknown spatial index option: {option}"))),
            OptionVerdict::UnknownEncoding(name) => Err(Anomaly::from_code(UNKNOWN_ENCODING, format!("Unknown geometry encoding: {name}"))),
            OptionVerdict::NotText => Err(Anomaly::from_code(INVALID_OPTION, "Spatial encoding option must be a string")),
        }
    }
}

fn utf8(value: &Value) -> Option<&str> {
    match value {
        Value::Utf8(text) => Some(text),
        _ => None,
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
    operand: &'a Operand, parameters: &'a BoundParameters,
) -> Result<Option<SpatialLiteral<&'a [u8], &'a str>>> {
    Ok(match operand {
        Fixed::Literal(literal) => Some(match literal {
            SpatialLiteral::Binary(bytes) => SpatialLiteral::Binary(bytes.as_slice()),
            SpatialLiteral::Text(text) => SpatialLiteral::Text(text.as_str()),
            SpatialLiteral::Number(number) => SpatialLiteral::Number(*number),
            SpatialLiteral::Null => SpatialLiteral::Null,
        }),
        Fixed::Parameter(index) => SpatialLiteral::from_value(parameters.get(*index)?),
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

/// A necessary equality or membership test on one declared field.
/// SQL lowers short IN lists to OR, so every branch must constrain the same column.
fn alternatives(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> Option<Vec<Fixed<Atom>>> {
    let mut pending = vec![expr];
    let mut values = Vec::new();
    while let Some(expr) = pending.pop() {
        if let Expr::Binary { op: BinaryOp::Or, left, right } = expr {
            pending.push(right);
            pending.push(left);
        } else {
            values.extend(disjunct_values(expr, column, context)?);
        }
    }
    Some(values)
}

/// The values that one disjunct leaves for the column, if it is an equality with a fixed operand or a list of them.
fn disjunct_values(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> Option<Vec<Fixed<Atom>>> {
    match expr {
        Expr::Binary { op: BinaryOp::Eq, left, right } => {
            let (names_left, names_right) = (is_column(left, column, context), is_column(right, column, context));
            let other = spatial_step::equality_operand_step(left, right, names_left, names_right)?;
            Some(vec![fixed_operand(other, Atom::of)?])
        }
        Expr::In { expr, values: items, negated } => {
            spatial_step::membership_step(is_column(expr, column, context), *negated, items.len())?;
            items.iter().map(|item| fixed_operand(item, Atom::of)).collect()
        }
        _ => None,
    }
}

/// Keep the constructor and its fixed operands together. A constructed
/// probe must fall back to SQL if its WKB cannot be prepared at read time.
#[derive(Clone, Debug, PartialEq)]
enum Region {
    Tagged(Operand),
    Wkb(Constructor),
}

#[derive(Clone, Debug, PartialEq)]
enum Constructor {
    Raw(Operand),
    Text(Operand),
    GeoJson(Operand),
    Point([Operand; 2]),
    Envelope([Operand; 4]),
}

fn coordinates<const N: usize>(args: &[Operand; N], parameters: &BoundParameters) -> Result<Option<[f64; N]>> {
    let mut numbers = [0.0; N];
    for (number, arg) in numbers.iter_mut().zip(args) {
        let Some(SpatialLiteral::Number(n)) = resolve(arg, parameters)? else { return Ok(None); };
        *number = n;
    }
    Ok(Some(numbers))
}

fn text<'a>(arg: &'a Operand, parameters: &'a BoundParameters) -> Result<Option<&'a str>> {
    Ok(match resolve(arg, parameters)? {
        Some(SpatialLiteral::Text(text)) => Some(text),
        _ => None,
    })
}

fn binary<'a>(arg: &'a Operand, parameters: &'a BoundParameters) -> Result<Option<&'a [u8]>> {
    Ok(match resolve(arg, parameters)? {
        Some(SpatialLiteral::Binary(bytes)) => Some(bytes),
        _ => None,
    })
}

fn bind_wkb(arg: &Operand, parameters: &BoundParameters, work: &mut GeometryWork) -> Result<Option<Vec<u8>>> {
    let Some(bytes) = binary(arg, parameters)? else { return Ok(None); };
    if work.allocate(bytes.len().saturating_add(1)).is_err() { return Ok(None); }
    Ok(SpatialValue::Geometry(bytes).encode().ok())
}

/// The WKB of a constructor's input. One that cannot be encoded leaves the scalar to report it.
fn encoded(input: Option<GeometryInput<'_>>, work: &mut GeometryWork) -> Option<Vec<u8>> {
    input.and_then(|input| input.encode(work).ok())
}

impl Constructor {
    fn of(id: ScalarId, args: &[Expr]) -> Option<Self> {
        Some(match (id, args) {
            (ScalarId::StMakePoint, [x, y]) => Self::Point([operand(x)?, operand(y)?]),
            (ScalarId::StMakeEnvelope, [w, s, e, n]) => Self::Envelope([operand(w)?, operand(s)?, operand(e)?, operand(n)?]),
            (_, [encoded]) => return Self::of_encoded(id, operand(encoded)?),
            _ => return None,
        })
    }

    /// The constructor that reads its whole geometry from one operand.
    fn of_encoded(id: ScalarId, encoded: Operand) -> Option<Self> {
        match id {
            ScalarId::StGeomFromWkb => Some(Self::Raw(encoded)),
            ScalarId::StGeomFromText => Some(Self::Text(encoded)),
            ScalarId::StGeomFromGeoJson => Some(Self::GeoJson(encoded)),
            _ => None,
        }
    }

    fn form(&self) -> ConstructorKind {
        match self {
            Self::Raw(_) => ConstructorKind::Raw,
            Self::Text(_) => ConstructorKind::Text,
            Self::GeoJson(_) => ConstructorKind::GeoJson,
            Self::Point(_) => ConstructorKind::Point,
            Self::Envelope(_) => ConstructorKind::Envelope,
        }
    }

    fn operands(&self) -> &[Operand] {
        match self {
            Self::Raw(arg) | Self::Text(arg) | Self::GeoJson(arg) => std::slice::from_ref(arg),
            Self::Point(args) => args,
            Self::Envelope(args) => args,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.push(spatial_step::constructor_tag(self.form()));
        for arg in self.operands() { encode_operand(arg, out); }
    }

    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        let [tag] = read_array::<1>(bytes)?;
        let mut next = || decode_operand(bytes);
        Ok(match spatial_step::constructor_kind(tag).ok_or_else(invalid_claim)? {
            ConstructorKind::Raw => Self::Raw(next()?),
            ConstructorKind::Text => Self::Text(next()?),
            ConstructorKind::GeoJson => Self::GeoJson(next()?),
            ConstructorKind::Point => Self::Point([next()?, next()?]),
            ConstructorKind::Envelope => Self::Envelope([next()?, next()?, next()?, next()?]),
        })
    }

    fn bind(&self, parameters: &BoundParameters, work: &mut GeometryWork) -> Result<Option<Vec<u8>>> {
        Ok(match self {
            Self::Raw(arg) => bind_wkb(arg, parameters, work)?,
            Self::Text(arg) => encoded(text(arg, parameters)?.map(GeometryInput::Wkt), work),
            Self::GeoJson(arg) => encoded(text(arg, parameters)?.map(GeometryInput::GeoJson), work),
            Self::Point(args) => encoded(coordinates(args, parameters)?.map(GeometryInput::Point), work),
            Self::Envelope(args) => encoded(coordinates(args, parameters)?.map(GeometryInput::Envelope), work),
        })
    }
}

impl Region {
    fn of(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Call { dispatch, args, .. } => Some(Self::Wkb(Constructor::of(dispatch.scalar_id(), args)?)),
            Expr::Literal(Value::Binary(_)) | Expr::Parameter { .. } => Some(Self::Tagged(operand(expr)?)),
            _ => None,
        }
    }

    fn is_null(&self, parameters: &BoundParameters) -> Result<bool> {
        let args = match self {
            Self::Tagged(arg) => std::slice::from_ref(arg),
            Self::Wkb(constructor) => constructor.operands(),
        };
        for arg in args {
            if matches!(resolve(arg, parameters)?, Some(SpatialLiteral::Null)) { return Ok(true); }
        }
        Ok(false)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Tagged(arg) => { out.push(0); encode_operand(arg, out); }
            Self::Wkb(constructor) => { out.push(1); constructor.encode(out); }
        }
    }

    fn decode(wkb: bool, bytes: &mut &[u8]) -> Result<Self> {
        if wkb { Constructor::decode(bytes).map(Self::Wkb) } else { decode_operand(bytes).map(Self::Tagged) }
    }

    /// The tagged bytes of the probe. Those that a constructor builds stay charged to `work`.
    fn tagged<'a>(&'a self, parameters: &'a BoundParameters, work: &mut GeometryWork) -> Result<Option<Cow<'a, [u8]>>> {
        match self {
            Self::Tagged(arg) => Ok(binary(arg, parameters)?.map(Cow::Borrowed)),
            Self::Wkb(constructor) => {
                let built = work.scoped(|work| constructor.bind(parameters, work))?;
                Ok(built.filter(|bytes| work.allocate(bytes.len()).is_ok()).map(Cow::Owned))
            }
        }
    }

    fn location(&self, parameters: &BoundParameters, work: &mut GeometryWork) -> Result<Option<Location>> {
        let Some(bytes) = self.tagged(parameters, work)? else { return Ok(None); };
        // Refusing a speculative decode leaves the scalar to report its own error.
        Ok(decode_location(&bytes, work).ok())
    }
}

/// These expressions share a closed cover but disagree on null and invalid radii.
#[derive(Clone, Debug, PartialEq)]
enum Radius {
    Match(Operand),
    DWithin(Operand),
    Comparison(Operand),
}

impl Radius {
    fn form(&self) -> RadiusKind {
        match self {
            Self::Match(_) => RadiusKind::Match,
            Self::DWithin(_) => RadiusKind::DWithin,
            Self::Comparison(_) => RadiusKind::Comparison,
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.push(spatial_step::radius_tag(self.form()));
        encode_operand(self.bound_operand(), out);
    }

    fn decode(bytes: &mut &[u8]) -> Result<Self> {
        let [tag] = read_array::<1>(bytes)?;
        let kind = spatial_step::radius_kind(tag).ok_or_else(invalid_claim)?;
        let bound = decode_operand(bytes)?;
        Ok(match kind {
            RadiusKind::Match => Self::Match(bound),
            RadiusKind::DWithin => Self::DWithin(bound),
            RadiusKind::Comparison => Self::Comparison(bound),
        })
    }

    fn bound_operand(&self) -> &Operand {
        match self {
            Self::Match(arg) | Self::DWithin(arg) | Self::Comparison(arg) => arg,
        }
    }
}

/// The operands of a claimed spatial predicate, resolved at read time.
#[derive(Clone, Debug, PartialEq)]
struct SpatialClaimPayload {
    region: Region,
    operation: Operand,
    radius: Option<Radius>,
    /// One list per declared column in payload order. An empty list leaves that column unconstrained.
    filters: Vec<Vec<Fixed<Atom>>>,
}

impl SpatialClaimPayload {
    /// `ST_DWithin` of a null radius matches nothing.
    fn is_null_dwithin(&self, radius: Option<f64>) -> bool {
        matches!(self.radius, Some(Radius::DWithin(_))) && radius.is_none()
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = vec![4, u8::from(self.radius.is_some())];
        self.region.encode(&mut out);
        encode_operand(&self.operation, &mut out);
        if let Some(radius) = &self.radius { radius.encode(&mut out); }
        for filter in &self.filters {
            let mut list = Vec::new();
            for value in filter {
                encode_fixed(value, &mut list, |atom, out| KeyCodec::encode_atom(atom.borrowed(), out));
            }
            write_bytes(&list, &mut out);
        }
        out
    }

    fn decode(mut bytes: &[u8], width: usize) -> Result<Self> {
        let [version, radius, encoding] = read_array::<3>(&mut bytes)?;
        let (has_radius, wkb) = spatial_step::claim_header_step(version, radius, encoding).ok_or_else(invalid_claim)?;
        let region = Region::decode(wkb, &mut bytes)?;
        let operation = decode_operand(&mut bytes)?;
        let radius = if has_radius { Some(Radius::decode(&mut bytes)?) } else { None };
        let filters = (0..width).map(|_| decode_filter(read_bytes(&mut bytes)?)).collect::<Result<_>>()?;
        if !spatial_step::read_whole(bytes.len()) {
            return Err(invalid_claim());
        }
        Ok(Self { region, operation, radius, filters })
    }

    fn of(expr: &Expr, declaration: &IndexDeclaration, context: &ClaimContext<'_>) -> Option<Self> {
        let column = declaration.columns.first()?;
        let (region, operation, radius) = match expr {
            Expr::Call { dispatch, args, .. } => call_operands(dispatch.scalar_id(), args, column, context)?,
            Expr::Binary { op, left, right } => {
                let (distance, limit) = upper_bound(*op, left, right)?;
                compared_operands(distance, limit, column, context)?
            }
            _ => return None,
        };
        Some(Self { region, operation, radius, filters: Vec::new() })
    }

    /// What the claim serves without the shape of its probe.
    fn unread(&self, operation: &str, radius: Option<f64>) -> UnreadCover {
        let tagged = matches!(self.region, Region::Tagged(_));
        spatial_step::unread_cover_step(tagged, self.is_null_dwithin(radius), operation == "all")
    }

    /// Which postings the claim can reach once the shape of its probe is read.
    fn reach(&self, radius: Option<f64>) -> Reach {
        let compared = matches!(self.radius, Some(Radius::Comparison(_)));
        spatial_step::reach_step(self.is_null_dwithin(radius), compared, radius.is_none_or(|r| r < 0.0))
    }

    fn restriction(&self, order: Option<&Region>) -> spatial_step::Restriction {
        let name = match &self.operation {
            Fixed::Literal(SpatialLiteral::Text(name)) => name.as_str(),
            _ => return spatial_step::Restriction::Narrow,
        };
        spatial_step::restriction_step(
            name == "within_distance", self.radius.is_some(), order.map(|probe| probe == &self.region),
            matches!(name, "disjoint" | "all"),
        )
    }

    /// Keep a parameter until a finite nonnegative literal is available for this probe.
    fn literal_bound(&self) -> f64 {
        match self.radius.as_ref().map(Radius::bound_operand) {
            Some(Fixed::Literal(SpatialLiteral::Number(r))) if r.is_finite() && *r >= 0.0 => *r,
            _ => f64::INFINITY,
        }
    }

    fn bind_filters<'a>(&'a self, parameters: &'a BoundParameters) -> Result<Vec<Vec<AtomRef<'a>>>> {
        self.filters.iter().map(|filter| {
            filter.iter().map(|value| Ok(match value {
                Fixed::Literal(atom) => atom.borrowed(),
                Fixed::Parameter(index) => AtomRef::of(parameters.get(*index)?).unwrap_or(AtomRef::Unordered),
            })).collect()
        }).collect()
    }
}

fn decode_filter(mut list: &[u8]) -> Result<Vec<Fixed<Atom>>> {
    let mut values = Vec::new();
    while !list.is_empty() {
        values.push(decode_fixed(&mut list, KeyCodec::decode_atom).map_err(|_| invalid_claim())?);
    }
    Ok(values)
}

fn call_operands(
    scalar: ScalarId, args: &[Expr], column: &str, context: &ClaimContext<'_>,
) -> Option<(Region, Operand, Option<Radius>)> {
    if scalar == ScalarId::SpatialMatch {
        match_operands(args, column, context)
    } else {
        relation_operands(scalar, args, column, context)
    }
}

/// The two sides of an inequality, the one that is bounded from above first.
fn upper_bound<'a>(op: BinaryOp, left: &'a Expr, right: &'a Expr) -> Option<(&'a Expr, &'a Expr)> {
    match op {
        BinaryOp::Lt | BinaryOp::LtEq => Some((left, right)),
        BinaryOp::Gt | BinaryOp::GtEq => Some((right, left)),
        _ => None,
    }
}

fn names_within_distance(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Value::Utf8(name)) if name == "within_distance")
}

fn match_operands(args: &[Expr], column: &str, context: &ClaimContext<'_>) -> Option<(Region, Operand, Option<Radius>)> {
    let names_radius = spatial_step::names_radius(args.len())?;
    let [Expr::Column { id, .. }, region, operation, rest @ ..] = args else { return None; };
    if context.column_name(*id)? != column { return None; }
    let (region, operation) = spatial_step::direction_step(names_within_distance(region), (region, operation), (operation, region));
    let region = Region::of(region)?;
    let operation = operand(operation)?;
    let radius = if names_radius { Some(Radius::Match(operand(rest.first()?)?)) } else { None };
    Some((region, operation, radius))
}

fn relation_operands(
    scalar: ScalarId, args: &[Expr], column: &str, context: &ClaimContext<'_>,
) -> Option<(Region, Operand, Option<Radius>)> {
    let [left, right, rest @ ..] = args else { return None; };
    let (id, region, reversed) = indexed_pair(left, right)?;
    if context.column_name(id)? != column { return None; }
    let name = relation_name(scalar, reversed)?;
    let distance = spatial_step::distance_arity_step(scalar == ScalarId::StDWithin, rest.len())?;
    let radius = if distance { Some(Radius::DWithin(operand(rest.first()?)?)) } else { None };
    Some((Region::of(region)?, Fixed::Literal(SpatialLiteral::Text(name.into())), radius))
}

/// Each relation that the index serves, with its name and that of its inverse. A symmetric one is its own inverse.
const RELATIONS: [(ScalarId, &str, &str); 10] = [
    (ScalarId::StContains, "contains", "within"),
    (ScalarId::StWithin, "within", "contains"),
    (ScalarId::StCovers, "covers", "covered_by"),
    (ScalarId::StCoveredBy, "covered_by", "covers"),
    (ScalarId::StIntersects, "intersects", "intersects"),
    (ScalarId::StTouches, "touches", "touches"),
    (ScalarId::StCrosses, "crosses", "crosses"),
    (ScalarId::StOverlaps, "overlaps", "overlaps"),
    (ScalarId::StEquals, "equals", "equals"),
    (ScalarId::StDWithin, "within_distance", "within_distance"),
];

fn relation_name(scalar: ScalarId, reversed: bool) -> Option<&'static str> {
    RELATIONS.into_iter().find(|(relation, ..)| *relation == scalar)
        .map(|(_, direct, inverse)| spatial_step::direction_step(reversed, direct, inverse))
}

fn indexed_pair<'a>(left: &'a Expr, right: &'a Expr) -> Option<(rtdb_plan::ColumnId, &'a Expr, bool)> {
    match (left, right) {
        (Expr::Column { id, .. }, probe) => Some((*id, probe, false)),
        (probe, Expr::Column { id, .. }) => Some((*id, probe, true)),
        _ => None,
    }
}

fn inline_filters(declaration: &IndexDeclaration, context: &ClaimContext<'_>) -> Vec<Vec<Fixed<Atom>>> {
    declaration.partition_columns.iter().map(|name| {
        conjuncts(context.predicates).find_map(|expr| alternatives(expr, name, context)).unwrap_or_default()
    }).collect()
}

/// The operands of a distance of two shapes under an upper bound.
/// A closed cover nominates the boundary for either comparison.
/// The original SQL expression retains strictness and nulls.
fn compared_operands(
    distance: &Expr, limit: &Expr, column: &str, context: &ClaimContext<'_>,
) -> Option<(Region, Operand, Option<Radius>)> {
    let Expr::Call { args, .. } = distance else { return None; };
    let (id, region) = distance_probe(distance)?;
    if args.len() != 2 || context.column_name(id)? != column { return None; }
    Some((region, Fixed::Literal(SpatialLiteral::Text("within_distance".into())), Some(Radius::Comparison(operand(limit)?))))
}

fn distance_probe(expr: &Expr) -> Option<(rtdb_plan::ColumnId, Region)> {
    let Expr::Call { dispatch, args, .. } = expr else { return None; };
    let [a, b, rest @ ..] = args.as_slice() else { return None; };
    let (id, probe, reversed) = indexed_pair(a, b)?;
    let scalar = dispatch.scalar_id();
    let (standard, spatial) = (scalar == ScalarId::StDistance, scalar == ScalarId::SpatialDistance);
    if !spatial_step::distance_form_step(standard, spatial, reversed, indexed_metric(rest)) { return None; }
    Some((id, Region::of(probe)?))
}

/// Whether the arguments behind the two shapes name a metric that the index bounds, or none where there are none.
fn indexed_metric(rest: &[Expr]) -> Option<bool> {
    match rest {
        [] => None,
        [Expr::Literal(Value::Utf8(metric))] => Some(matches!(metric.as_str(), "wgs84_geometry_m" | "wgs84_reported_center_m")),
        _ => Some(false),
    }
}

fn order_claim(context: &ClaimContext<'_>, declaration: &IndexDeclaration) -> Option<(ClaimShape, Region)> {
    let first = context.order_by?.first()?;
    if first.descending || first.nulls_first || !context.bounded_sort { return None; }
    let (id, probe) = distance_probe(&first.expr)?;
    if context.column_name(id)? != declaration.columns.first()? { return None; }
    Some((ordered_shape(first), probe))
}

pub struct SpatialClaimProvider;

impl ClaimProvider for SpatialClaimProvider {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        self.propose_join(context, context.predicates)
    }

    fn propose_join(&self, context: &ClaimContext<'_>, probes: &[Expr]) -> Vec<AccessClaim> {
        if context.points { return Vec::new(); }
        declarations(context, SPATIAL_KIND).filter_map(|declaration| propose_for(context, declaration, probes)).collect()
    }
}

/// The conjuncts of a scan that its spatial index serves, by what they do to the read.
#[derive(Default)]
struct Restrictions {
    capped: Option<SpatialClaimPayload>,
    narrow: Option<SpatialClaimPayload>,
    unrestricted: Option<SpatialClaimPayload>,
}

impl Restrictions {
    /// Files one conjunct under an order by the distance to `probe`.
    fn add(&mut self, payload: SpatialClaimPayload, probe: Option<&Region>) {
        use spatial_step::Restriction;
        match payload.restriction(probe) {
            Restriction::Cap => {
                let prior = self.capped.as_ref().map(|old| (old.region == payload.region, payload.literal_bound() < old.literal_bound()));
                if spatial_step::replace_cap_step(prior) { self.capped = Some(payload); }
            }
            Restriction::Unrestricted => { self.unrestricted.get_or_insert(payload); }
            Restriction::Narrow => self.narrow = Some(payload),
        }
    }
}

fn propose_for(context: &ClaimContext<'_>, declaration: &IndexDeclaration, probes: &[Expr]) -> Option<AccessClaim> {
    use spatial_step::Selection;

    let order = order_claim(context, declaration);
    let mut found = Restrictions::default();
    for payload in conjuncts(probes).filter_map(|expr| SpatialClaimPayload::of(expr, declaration, context)) {
        found.add(payload, order.as_ref().map(|(_, probe)| probe));
    }
    let Restrictions { capped, narrow, unrestricted } = found;
    let (shape, cost, mut payload) = match spatial_step::selection_step(order, capped, narrow, unrestricted)? {
        Selection::Ordered((shape, region), cap) => {
            let radius = cap.and_then(|claim| claim.radius);
            let operation = Fixed::Literal(SpatialLiteral::Text("nearest".into()));
            (shape, 15, SpatialClaimPayload { region, operation, radius, filters: Vec::new() })
        }
        Selection::Narrow(payload) => (ClaimShape::Narrow, 25, payload),
    };
    payload.filters = inline_filters(declaration, context);
    Some(claim(declaration, shape, cost, payload.encode()))
}

pub struct SpatialReader;

#[derive(Debug, PartialEq)]
enum Cover {
    /// SQL cannot match, including on a residual posting.
    Empty,
    /// The scalar must evaluate on primary rows to preserve errors or comparison semantics.
    Primary,
    Whole,
    /// Even zero cell ranges require the residual prefix.
    Ranges(Vec<rtdb_geometry::KeyRange>),
}

fn cover(
    payload: &SpatialClaimPayload, parameters: &BoundParameters, memory: &Arc<MemoryBudget>,
) -> Result<Cover> {
    if payload.region.is_null(parameters)? { return Ok(Cover::Empty); }
    let Some((operation, radius)) = bound_operation(payload, parameters)? else { return Ok(Cover::Primary); };
    match payload.unread(operation, radius) {
        UnreadCover::Nothing => Ok(Cover::Empty),
        UnreadCover::Everything => Ok(Cover::Whole),
        UnreadCover::Shape => shape_cover(payload, operation, radius, parameters, memory),
    }
}

/// The operation and radius of a claim, if their operands are bound to a text and a radius.
fn bound_operation<'a>(
    payload: &'a SpatialClaimPayload, parameters: &'a BoundParameters,
) -> Result<Option<(&'a str, Option<f64>)>> {
    let Some(operation) = text(&payload.operation, parameters)? else { return Ok(None); };
    Ok(radius_of(payload, parameters)?.map(|radius| (operation, radius)))
}

/// The cover once the shape of the probe is read.
/// Constructors execute before the scalar, including when its radius is null.
fn shape_cover(
    payload: &SpatialClaimPayload, operation: &str, radius: Option<f64>, parameters: &BoundParameters,
    memory: &Arc<MemoryBudget>,
) -> Result<Cover> {
    let Some(_lease) = memory.try_reserve(WORK_BYTES) else { return Ok(Cover::Primary); };
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let Some(region) = payload.region.location(parameters, &mut work)? else { return Ok(Cover::Primary); };
    Ok(match payload.reach(radius) {
        Reach::Nothing => Cover::Empty,
        Reach::Residual => Cover::Ranges(Vec::new()),
        Reach::Cells => cell_cover(&payload.region, region, operation, radius, &mut work),
    })
}

/// The cells that a probe of a named operation reaches. An operation that is none leaves the scalar to refuse it.
fn cell_cover(probe: &Region, region: Location, operation: &str, radius: Option<f64>, work: &mut GeometryWork) -> Cover {
    let Ok(predicate) = parse_predicate(operation, radius, false) else { return Cover::Primary; };
    predicate_cover(probe, region, predicate, work)
}

fn predicate_cover(probe: &Region, region: Location, predicate: Predicate, work: &mut GeometryWork) -> Cover {
    if !spatial_step::coverable(predicate.cover_predicate().is_some(), matches!(predicate, Predicate::Nearest { .. })) {
        return Cover::Whole;
    }
    match (spatial_step::cover_result_step(region_cover(region, predicate, work)), probe) {
        (Some(ranges), _) => Cover::Ranges(ranges),
        (None, Region::Wkb(_)) => Cover::Primary,
        (None, Region::Tagged(_)) => Cover::Whole,
    }
}

/// The radius of a claim, where null names none. None if its operand is no radius at all.
fn radius_of(payload: &SpatialClaimPayload, parameters: &BoundParameters) -> Result<Option<Option<f64>>> {
    let Some(radius) = &payload.radius else { return Ok(Some(None)); };
    Ok(match resolve(radius.bound_operand(), parameters)? {
        Some(SpatialLiteral::Null) => Some(None),
        Some(SpatialLiteral::Number(number)) => Some(Some(number)),
        _ => None,
    })
}

/// The cover of `region` within the budget of one read.
fn region_cover(region: Location, predicate: Predicate, work: &mut GeometryWork) -> Result<Option<Vec<rtdb_geometry::KeyRange>>> {
    predicate.validate_region(&region).map_err(geometry_error)?;
    let prepared = prepare_geometry(predicate, region.geometry, work, |_, _| Ok(())).map_err(|(_, error)| error)?;
    predicate.cover(&prepared, work).map_err(geometry_error)
}

/// A contiguous key range per covered cell interval, followed by the residual prefix.
fn spatial_ranges<'cover>(
    place: &[u8], cover: Option<&'cover [rtdb_geometry::KeyRange]>,
) -> impl Iterator<Item = KeyRange> + use<'cover> {
    let prefix = ordered_component(place);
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
    }).unwrap_or_else(|| prefix_range(ordered_component(b"")))
}

fn spatial_entries<'read, 'section>(
    read: &'read IndexRead<'section>,
    places: &'read [Vec<u8>],
    bounds: TemporalBounds,
    now: i64,
    cover: Option<&'read [rtdb_geometry::KeyRange]>,
) -> impl Iterator<Item = &'section SignedEntry> + 'read {
    place_entries(read, places, bounds, now, move |place| spatial_ranges(place, cover))
}

fn corrupt_posting() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid SQL spatial posting")
}

fn atom_matches(stored: &Atom, bound: AtomRef<'_>) -> bool {
    spatial_step::posting_atom_step(
        matches!(stored, Atom::Null), matches!(bound, AtomRef::Null),
        stored.family() == bound.family(), bound.is_bound(),
        stored.borrowed() == bound,
    )
}

fn check_posting_key(entry: &SignedEntry) -> Result<()> {
    let (marker, posting) = posting_key(entry)?.split_first().ok_or_else(corrupt_posting)?;
    let id = match spatial_step::posting_kind(*marker, GEOMETRY_RESIDUAL, COVERING_GEOMETRY) {
        PostingKind::Residual => posting,
        PostingKind::Covering => split_instant(posting).ok_or_else(corrupt_posting)?.1,
        PostingKind::Corrupt => return Err(corrupt_posting()),
    };
    let (iid, rest) = split_ordered_component_cow(id).ok_or_else(corrupt_posting)?;
    if !spatial_step::posting_id_step(iid.as_ref() == entry.version.iid.as_slice(), rest.len()) { return Err(corrupt_posting()); }
    Ok(())
}

/// Reads the next inline field and tests it against its filter, of which an empty one leaves the field unconstrained.
fn next_field_matches(payload: &mut &[u8], filter: &[AtomRef<'_>]) -> Result<bool> {
    if filter.is_empty() {
        let field = *payload;
        *payload = skip_ordered_field(field).or_else(|| split_wide_field(field).map(|(_, rest)| rest))
            .ok_or_else(corrupt_posting)?;
        return Ok(true);
    }
    let stored = KeyCodec::decode_atom(payload).map_err(|_| corrupt_posting())?;
    Ok(filter.iter().any(|&bound| atom_matches(&stored, bound)))
}

/// The seek has already established cover membership. Check the posting frame and
/// its inline SQL atoms before admitting the first matching version of an IID.
fn matches_posting(entry: &SignedEntry, filters: &[Vec<AtomRef<'_>>]) -> Result<bool> {
    check_posting_key(entry)?;
    let (mut payload, _) = entry.payload.split_last_chunk::<8>().ok_or_else(corrupt_posting)?;
    for filter in filters {
        if !next_field_matches(&mut payload, filter)? { return Ok(false); }
    }
    if !spatial_step::read_whole(payload.len()) { return Err(corrupt_posting()); }
    Ok(true)
}

fn nominate(
    entry: &SignedEntry, population: IndexPopulation, filters: &[Vec<AtomRef<'_>>], candidates: &mut Candidates,
) -> Result<()> {
    let iid = Iid(entry.version.iid);
    if population.may_contain(iid) {
        candidates.insert_if(iid, || matches_posting(entry, filters))?;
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
        check_cancellation(partition)?;
        let payload = SpatialClaimPayload::decode(&claim.payload, declaration.partition_columns.len())?;
        match &claim.shape {
            ClaimShape::Ordered { order_key, descending: false, nulls_first: false } =>
                nearest::read(order_key, &payload, declaration, partition).await,
            ClaimShape::Ordered { .. } => Err(invalid_claim()),
            ClaimShape::Narrow => read_narrow(&payload, declaration, partition).await,
        }
    }
}

async fn read_narrow(
    payload: &SpatialClaimPayload, declaration: &IndexDeclaration, partition: &PartitionReadContext<'_>,
) -> Result<IndexAnswer> {
    match cover(payload, partition.parameters, partition.memory)? {
        Cover::Empty => Candidates::new(partition.partition.admission()?).finish(),
        Cover::Primary => Ok(IndexAnswer::Primary),
        Cover::Whole => scan_cover(payload, None, declaration, partition).await,
        Cover::Ranges(ranges) => scan_cover(payload, Some(ranges.as_slice()), declaration, partition).await,
    }
}

/// Nominates every row that the postings in the cover admit. Without a cover it reads the whole index.
async fn scan_cover(
    payload: &SpatialClaimPayload, cover: Option<&[rtdb_geometry::KeyRange]>, declaration: &IndexDeclaration,
    partition: &PartitionReadContext<'_>,
) -> Result<IndexAnswer> {
    let filters = payload.bind_filters(partition.parameters)?;
    let held = capture(partition, declaration, 0, &home_range(cover)).await?;
    let read = held.read();
    let mut candidates = Candidates::new(partition.partition.admission()?);
    for entry in spatial_entries(&read, held.places(), partition.bounds, partition.index_clock(), cover) {
        check_cancellation(partition)?;
        nominate(entry, partition.population, &filters, &mut candidates)?;
    }
    candidates.finish()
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
    fn spatial_filters_admit_only_the_first_in_scope_hit_and_keep_uncertain_comparisons() {
        use rtdb_format_keys::ordered_index_key::float_order;
        use rtdb_index::{projection::VersionId, section::{Sign, Summary, ValidSlice}};
        use rtdb_storage_encoding::index_key::ordered_bytes;

        let version = VersionId { iid: [7; 16], system_from: 10, version: 0, ordinal: 1 };
        let posting = |body: &[u8], atom: AtomRef<'_>| {
            let mut key = ordered_component(b"");
            key.extend_from_slice(body);
            ordered_bytes(&version.iid, &mut key);
            version.encode(&mut key);
            ValidSlice { from: 0, to: 50 }.append(&mut key);
            let mut payload = Vec::new();
            KeyCodec::encode_atom(atom, &mut payload);
            payload.extend_from_slice(&i64::MAX.to_be_bytes());
            SignedEntry { key, version, at: 1, time: 10, sign: Sign::Plus, payload, summary: Summary::default() }
        };
        let cell = covering_key(5);
        let hit = posting(&cell, AtomRef::Integer(1));
        let miss = posting(&cell, AtomRef::Integer(2));
        let residual = posting(&[GEOMETRY_RESIDUAL], AtomRef::Integer(1));
        let bad = posting(&[2], AtomRef::Integer(1));
        let filters = [vec![AtomRef::Integer(1), AtomRef::Null]];
        assert!(!matches_posting(&posting(&cell, AtomRef::Null), &filters).unwrap());
        assert!(matches_posting(&posting(&cell, AtomRef::Unordered), &filters).unwrap());
        assert!(matches_posting(&hit, &[vec![AtomRef::FloatOrder(float_order(1.0))]]).unwrap());
        let zero = posting(&cell, AtomRef::FloatOrder(float_order(-0.0)));
        assert!(matches_posting(&zero, &[vec![AtomRef::FloatOrder(float_order(0.0))]]).unwrap());
        assert!(matches_posting(&bad, &filters).is_err());
        assert!(matches_posting(&hit, &[]).is_err());
        let mut truncated = hit.clone();
        truncated.payload.truncate(8);
        assert!(matches_posting(&truncated, &filters).is_err());

        let memory = MemoryBudget::new(1 << 20);
        let mut candidates = Candidates::new(rtdb_query_scan::side_index::read_charge(&memory).unwrap());
        let iid = Iid(version.iid);
        let outside = IndexPopulation::Residual(Some((Iid([8; 16]), Iid([9; 16]))));
        let inside = IndexPopulation::Residual(Some((iid, iid)));
        let initial = memory.used_bytes();
        nominate(&residual, outside, &filters, &mut candidates).unwrap();
        nominate(&miss, inside, &filters, &mut candidates).unwrap();
        assert!(!candidates.contains(iid));
        assert_eq!(memory.used_bytes(), initial);
        nominate(&hit, inside, &filters, &mut candidates).unwrap();
        assert!(candidates.contains(iid));
        let charged = memory.used_bytes();
        nominate(&bad, inside, &filters, &mut candidates).unwrap();
        nominate(&residual, inside, &filters, &mut candidates).unwrap();
        assert_eq!(memory.used_bytes(), charged);
        let IndexAnswer::Candidates(ids) = candidates.finish().unwrap() else { panic!("expected spatial candidates") };
        assert_eq!(ids.len(), 1);
    }

    #[test]
    fn partitioned_sql_claims_seek_the_same_cells_before_testing_any_subset_of_inline_filters() {
        use rtdb_fold_persisted::index::sql::{WrittenRows, targets, write_entries};
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
        use rtdb_index::section::{EraseMask, Section};
        use rtdb_plan::{ColumnId, Field, QualifiedTable, TableBinding};
        use rtdb_storage_encoding::{id::PlacementClass, position::TxId, time::EventPosition};
        use {rtdb_storage_encoding::{
            logical::{LogicalType, ScalarType},
            ordered::StructFields,
            spatial_geometry::SpatialValue,
}, rtdb_value::{
            time::Interval,
            timestamp::Timestamp,
}};

        let declaration = IndexDeclaration {
            table: TableRef::new("public", "places"), name: "by_location".into(), kind: SPATIAL_KIND,
            columns: vec!["geom".into()], partition_columns: vec!["zone".into(), "level".into()],
            generation: 1, spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        };
        let targets = targets(&declaration, 0).unwrap();
        let point = |coords| {
            let geometry = Geometry::new(Kind::Point, coords, GeometrySpace::wgs84_xy());
            Value::Binary(SpatialValue::Geometry(&geometry.wkb()).encode().unwrap())
        };
        let east = point(Coords::Point([180.0, 12.5]));
        let west = point(Coords::Point([-180.0, 12.5]));
        let empty = point(Coords::Empty);
        let put = |id: u8, zone: &str, level, geom| StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal: id.into() }),
            origin: None, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(id.into())), ("geom".into(), geom),
                ("zone".into(), Value::Utf8(zone.into())), ("level".into(), Value::I64(level)),
            ])),
        };
        let rows = WrittenRows::read(vec![
            put(1, "a", 1, east.clone()), put(2, "b", 2, west), put(3, "a", 2, point(Coords::Point([0.0, 0.0]))),
            put(4, "a", 2, Value::Binary(vec![9])), put(5, "a", 2, empty.clone()), put(6, "a", 2, Value::Null),
            put(7, "a", 2, east.clone()),
        ], Timestamp::MIN, |_, _, _| Ok(Vec::new())).unwrap();
        let mut delta = write_entries(&targets, &rows, &PlacementClass::Home).unwrap();
        let sections = [Section::new(delta.remove(&targets[0].key).unwrap())];
        let erased = sections[0].entries().iter().find(|entry| entry.version.iid == [7; 16]).unwrap().version;
        let mask = EraseMask::new([erased]);
        let read = IndexRead::new(&sections, 1, &mask);
        let field = |id, name: &str, scalar| Field {
            id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(scalar),
        };
        let columns = [field(0, "geom", ScalarType::Binary), field(1, "zone", ScalarType::Utf8), field(2, "level", ScalarType::I64)];
        let table = TableBinding::new(
            QualifiedTable { database: "rtdb".into(), table: declaration.table.clone() }, None,
            columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect::<StructFields<_>>(),
        );
        let memory = MemoryBudget::new(32 << 20);
        let parameters = BoundParameters::bind(&[], vec![Value::I64(2)]).unwrap();
        let scan = |region: &Value, operation: &str, mut predicates: Vec<Expr>| {
            predicates.push(Expr::call(ScalarId::SpatialMatch, vec![
                columns[0].expression(), Expr::Literal(region.clone()), Expr::Literal(Value::Utf8(operation.into())),
            ]).unwrap());
            let claims = SpatialClaimProvider.propose(&ClaimContext {
                table: &table, columns: &columns, predicates: &predicates, order_by: None, bounded_sort: false, top_k: None,
                points: false, declarations: std::slice::from_ref(&declaration),
            });
            let [claim] = claims.as_slice() else { panic!("expected one spatial claim") };
            let payload = SpatialClaimPayload::decode(&claim.payload, 2).unwrap();
            let filters = payload.bind_filters(&parameters).unwrap();
            let cover = match cover(&payload, &parameters, &memory).unwrap() {
                Cover::Whole if operation == "disjoint" => None,
                Cover::Ranges(ranges) if operation != "disjoint" => Some(ranges),
                other => panic!("unexpected cover for {operation}: {other:?}"),
            };
            let mut visited = Vec::new();
            let mut candidates = Candidates::new(rtdb_query_scan::side_index::read_charge(&memory).unwrap());
            for entry in spatial_entries(&read, &[Vec::new()], TemporalBounds::default(), 10, cover.as_deref()) {
                visited.push(entry.version.iid[0]);
                nominate(entry, IndexPopulation::Residual(None), &filters, &mut candidates).unwrap();
            }
            visited.sort_unstable();
            let IndexAnswer::Candidates(ids) = candidates.finish().unwrap() else { panic!("expected candidates") };
            (visited, ids.iter().map(|iid| iid.0[0]).collect::<Vec<_>>())
        };
        let zone = Expr::binary(BinaryOp::Eq, Expr::Literal(Value::Utf8("a".into())), columns[1].expression());
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        let level = Expr::binary(BinaryOp::Eq, columns[2].expression(), parameter.clone());
        let either = Expr::binary(BinaryOp::Or, level.clone(),
            Expr::binary(BinaryOp::Eq, columns[2].expression(), Expr::Literal(Value::I64(3))));
        let member = Expr::In { expr: Box::new(columns[2].expression()), values: vec![parameter], negated: false };
        let visited = vec![1, 2, 4];
        assert_eq!(scan(&east, "intersects", vec![]), (visited.clone(), visited.clone()));
        assert_eq!(scan(&east, "intersects", vec![zone.clone()]), (visited.clone(), vec![1, 4]));
        for test in [level.clone(), either, member] {
            assert_eq!(scan(&east, "intersects", vec![test]), (visited.clone(), vec![2, 4]));
        }
        let mixed = Expr::binary(BinaryOp::Or, zone.clone(), level.clone());
        assert_eq!(scan(&east, "intersects", vec![mixed]), (visited.clone(), visited.clone()));
        let both = Expr::binary(BinaryOp::And, zone.clone(), level);
        assert_eq!(scan(&east, "intersects", vec![both]), (visited, vec![4]));
        assert_eq!(scan(&empty, "equals", vec![zone.clone()]), (vec![4, 5], vec![4, 5]));
        assert_eq!(scan(&empty, "intersects", vec![]), (vec![4], vec![4]));
        assert_eq!(scan(&east, "disjoint", vec![zone]), (vec![1, 2, 3, 4, 5], vec![1, 3, 4, 5]));
    }

    #[test]
    fn standard_calls_claim_only_positive_conjuncts_and_preserve_operands_and_filters() {
        use rtdb_plan::{ColumnId, Field, QualifiedTable, SortExpr, TableBinding, UnaryOp};
        use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, ordered::StructFields};

        let declaration = IndexDeclaration {
            table: TableRef::new("public", "places"), name: "geo".into(), kind: SPATIAL_KIND,
            columns: vec!["geometry".into()], partition_columns: vec!["zone".into()],
            generation: 1, spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        };
        let field = |id, name: &str, ty| Field {
            id: ColumnId(id), name: name.into(), data_type: LogicalType::Scalar(ty).maybe(),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let columns = [field(0, "geometry", ScalarType::Binary), field(1, "zone", ScalarType::I64)];
        let table = TableBinding::new(
            QualifiedTable { database: "rtdb".into(), table: declaration.table.clone() }, None,
            columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect::<StructFields<_>>(),
        );
        let claims = |predicates: &[Expr], order_by: Option<&[SortExpr]>, bounded_sort| {
            SpatialClaimProvider.propose(&ClaimContext {
                table: &table, columns: &columns, predicates, order_by, bounded_sort,
                top_k: if bounded_sort && predicates.is_empty() { Some(3) } else { None },
                points: false, declarations: std::slice::from_ref(&declaration),
            })
        };
        let parameter = |index, ty| Expr::Parameter { index, data_type: LogicalType::Scalar(ty) };
        let column = columns[0].expression();
        let probe = parameter(0, ScalarType::Binary);
        let zone = Expr::binary(BinaryOp::Eq, columns[1].expression(), parameter(1, ScalarType::I64));
        let filters = vec![vec![Fixed::Parameter(ParameterIndex(1))]];
        for (scalar, forward, reverse) in [
            (ScalarId::StContains, "contains", "within"),
            (ScalarId::StWithin, "within", "contains"),
            (ScalarId::StCovers, "covers", "covered_by"),
            (ScalarId::StCoveredBy, "covered_by", "covers"),
            (ScalarId::StIntersects, "intersects", "intersects"),
            (ScalarId::StTouches, "touches", "touches"),
            (ScalarId::StCrosses, "crosses", "crosses"),
            (ScalarId::StOverlaps, "overlaps", "overlaps"),
            (ScalarId::StEquals, "equals", "equals"),
            (ScalarId::StDWithin, "within_distance", "within_distance"),
        ] {
            for (a, b, name) in [(&column, &probe, forward), (&probe, &column, reverse)] {
                let mut args = vec![a.clone(), b.clone()];
                let within = scalar == ScalarId::StDWithin;
                if within { args.push(parameter(2, ScalarType::F64)); }
                let call = Expr::call(scalar, args).unwrap();
                let both = Expr::binary(BinaryOp::And, zone.clone(), call.clone());
                let proposed = claims(&[both], None, false);
                let [claim] = proposed.as_slice() else { panic!("no claim for {scalar:?}") };
                assert_eq!(claim.shape, ClaimShape::Narrow);
                let payload = SpatialClaimPayload::decode(&claim.payload, 1).unwrap();
                assert_eq!(payload.region, Region::Tagged(Fixed::Parameter(ParameterIndex(0))));
                assert_eq!(payload.operation, Fixed::Literal(SpatialLiteral::Text(name.into())));
                assert_eq!(payload.radius, within.then_some(Radius::DWithin(Fixed::Parameter(ParameterIndex(2)))));
                assert_eq!(payload.filters, filters);
                assert!(claims(&[Expr::unary(UnaryOp::Not, call.clone())], None, false).is_empty());
                assert!(claims(&[Expr::binary(BinaryOp::Or, call, zone.clone())], None, false).is_empty());
            }
        }
        let wrapped = Expr::call(ScalarId::StGeomFromWkb, vec![probe.clone()]).unwrap();
        let other = parameter(3, ScalarType::Binary);
        let radius = parameter(2, ScalarType::F64);
        let operation = Expr::Literal(Value::Utf8("within_distance".into()));
        let distance = |target: &Expr| [SortExpr {
            expr: Expr::call(ScalarId::StDistance, vec![column.clone(), target.clone()]).unwrap(),
            descending: false, nulls_first: false,
        }];
        let text = parameter(4, ScalarType::Utf8);
        let x = parameter(5, ScalarType::F64);
        let zero = Expr::Literal(Value::I64(0));
        let constructed = [
            Expr::call(ScalarId::StGeomFromText, vec![text.clone()]).unwrap(),
            Expr::call(ScalarId::StGeomFromGeoJson, vec![text]).unwrap(),
            Expr::call(ScalarId::StMakePoint, vec![x.clone(), zero.clone()]).unwrap(),
            Expr::call(ScalarId::StMakeEnvelope, vec![
                Expr::Literal(Value::I64(-10)), zero.clone(), x, Expr::Literal(Value::I64(5)),
            ]).unwrap(),
        ];
        for target in [&probe, &wrapped].into_iter().chain(&constructed) {
            for scalar in [ScalarId::StDistance, ScalarId::SpatialDistance] {
                for args in [vec![column.clone(), target.clone()], vec![target.clone(), column.clone()]] {
                    let d = Expr::call(scalar, args).unwrap();
                    for (op, left, right) in [
                        (BinaryOp::Lt, &d, &radius), (BinaryOp::LtEq, &d, &radius),
                        (BinaryOp::Gt, &radius, &d), (BinaryOp::GtEq, &radius, &d),
                    ] {
                        let comparison = Expr::binary(op, left.clone(), right.clone());
                        let proposed = claims(&[zone.clone(), comparison.clone()], None, false);
                        let [claim] = proposed.as_slice() else { panic!("no claim for {comparison:?}") };
                        let payload = SpatialClaimPayload::decode(&claim.payload, 1).unwrap();
                        assert_eq!(claim.shape, ClaimShape::Narrow);
                        assert_eq!(payload.region, Region::of(target).unwrap());
                        assert_eq!(payload.radius, Some(Radius::Comparison(Fixed::Parameter(ParameterIndex(2)))));
                        assert_eq!(payload.operation, Fixed::Literal(SpatialLiteral::Text("within_distance".into())));
                        assert_eq!(payload.filters, filters);
                        assert!(claims(&[Expr::binary(op, right.clone(), left.clone())], None, false).is_empty());
                        assert!(claims(&[Expr::binary(BinaryOp::Or, comparison, zone.clone())], None, false).is_empty());
                    }
                    let varying = Expr::binary(BinaryOp::LtEq, d.clone(), columns[1].expression());
                    assert!(claims(&[varying], None, false).is_empty());
                    let strict = Expr::binary(BinaryOp::Lt, d, Expr::Literal(Value::I64(50)));
                    let ordered = claims(&[strict], Some(&distance(target)), true);
                    let [claim] = ordered.as_slice() else { panic!("expected capped nearest") };
                    assert_eq!(claim.shape, ordered_shape(&distance(target)[0]));
                    assert_eq!(SpatialClaimPayload::decode(&claim.payload, 1).unwrap().literal_bound(), 50.);
                }
            }
            let metric_distance = Expr::call(ScalarId::SpatialDistance, vec![
                column.clone(), target.clone(), Expr::Literal(Value::Utf8("wgs84_geometry_m".into())),
            ]).unwrap();
            assert!(claims(&[Expr::binary(BinaryOp::LtEq, metric_distance, radius.clone())], None, false).is_empty());
        }
        let varying = Expr::call(ScalarId::StMakePoint, vec![columns[1].expression(), zero]).unwrap();
        assert!(Region::of(&varying).is_none());
        for target in [&probe, &wrapped] {
            let order = distance(target);
            let within = |radius| Expr::call(ScalarId::StDWithin, vec![column.clone(), target.clone(), radius]).unwrap();
            for (a, b) in [(100_000, 50), (50, 100_000)] {
                let both = Expr::binary(BinaryOp::And, within(Expr::Literal(Value::I64(a))), within(Expr::Literal(Value::I64(b))));
                for ordered in [false, true] {
                    let proposed = claims(&[within(radius.clone()), both.clone()], ordered.then_some(&order[..]), ordered);
                    let [claim] = proposed.as_slice() else { panic!("expected a distance bound") };
                    assert_eq!(claim.shape, if ordered { ordered_shape(&order[0]) } else { ClaimShape::Narrow });
                    let payload = SpatialClaimPayload::decode(&claim.payload, 1).unwrap();
                    assert_eq!(payload.radius, Some(Radius::DWithin(Fixed::Literal(SpatialLiteral::Number(50.)))));
                    assert!(SpatialClaimProvider.propose(&ClaimContext {
                        table: &table, columns: &columns, predicates: &[both.clone()],
                        order_by: ordered.then_some(&order[..]), bounded_sort: ordered,
                        top_k: None, points: true, declarations: std::slice::from_ref(&declaration),
                    }).is_empty());
                }
            }
            let area = Expr::call(ScalarId::StWithin, vec![column.clone(), other.clone()]).unwrap();
            for pred in [
                Expr::call(ScalarId::StDWithin, vec![target.clone(), column.clone(), radius.clone()]).unwrap(),
                Expr::call(ScalarId::SpatialMatch, vec![column.clone(), target.clone(), operation.clone(), radius.clone()]).unwrap(),
                Expr::call(ScalarId::SpatialMatch, vec![column.clone(), operation.clone(), target.clone(), radius.clone()]).unwrap(),
            ] {
                let both = Expr::binary(BinaryOp::And, area.clone(), pred.clone());
                let proposed = claims(&[zone.clone(), both], Some(&order), true);
                let [claim] = proposed.as_slice() else { panic!("expected capped nearest") };
                assert_eq!(claim.shape, ordered_shape(&order[0]));
                let payload = SpatialClaimPayload::decode(&claim.payload, 1).unwrap();
                assert_eq!(payload.region, Region::of(target).unwrap());
                assert_eq!(payload.filters, filters);
                assert_eq!(payload.radius.as_ref().map(Radius::bound_operand), Some(&Fixed::Parameter(ParameterIndex(2))));
                let proposed = claims(&[pred], Some(&distance(&other)), true);
                let [claim] = proposed.as_slice() else { panic!("expected region scan") };
                assert_eq!(claim.shape, ClaimShape::Narrow);
                assert_eq!(SpatialClaimPayload::decode(&claim.payload, 1).unwrap().region, payload.region);
            }
            for scalar in [ScalarId::StWithin, ScalarId::StCoveredBy, ScalarId::StIntersects] {
                let pred = Expr::call(scalar, vec![column.clone(), target.clone()]).unwrap();
                let proposed = claims(&[pred], Some(&order), true);
                let [claim] = proposed.as_slice() else { panic!("expected bounded region") };
                assert_eq!(claim.shape, ClaimShape::Narrow);
                assert_eq!(SpatialClaimPayload::decode(&claim.payload, 1).unwrap().region, Region::of(target).unwrap());
            }
        }
        let pred = Expr::call(ScalarId::StDWithin, vec![column.clone(), wrapped.clone(), radius]).unwrap();
        let proposed = claims(&[pred], Some(&distance(&probe)), true);
        assert!(matches!(proposed.as_slice(), [AccessClaim { shape: ClaimShape::Narrow, .. }]));
        let varying = Expr::call(ScalarId::StGeomFromWkb, vec![column.clone()]).unwrap();
        assert!(claims(&[], Some(&distance(&varying)), true).is_empty());
        for scalar in [ScalarId::StDistance, ScalarId::SpatialDistance] {
            for target in [probe.clone(), wrapped.clone(), Expr::Literal(Value::Binary(vec![0, 1, 3, 0, 0, 0, 0, 0, 0, 0]))] {
                for args in [vec![column.clone(), target.clone()], vec![target.clone(), column.clone()]] {
                    let expr = Expr::call(scalar, args).unwrap();
                    let order = |descending, nulls_first| [SortExpr { expr: expr.clone(), descending, nulls_first }];
                    for predicates in [vec![], vec![zone.clone()]] {
                        let proposed = claims(&predicates, Some(&order(false, false)), true);
                        let [claim] = proposed.as_slice() else { panic!("no ordered claim") };
                        assert_eq!(claim.shape, ordered_shape(&order(false, false)[0]));
                        let payload = SpatialClaimPayload::decode(&claim.payload, 1).unwrap();
                        assert_eq!(payload.filters[0].is_empty(), predicates.is_empty());
                        assert_eq!(Some(payload.region), Region::of(&target));
                        assert!(claims(&predicates, Some(&order(false, false)), false).is_empty());
                        assert!(claims(&predicates, Some(&order(true, false)), true).is_empty());
                        assert!(claims(&predicates, Some(&order(false, true)), true).is_empty());
                    }
                }
            }
            let varying = Expr::call(scalar, vec![column.clone(), column.clone()]).unwrap();
            let order = [SortExpr { expr: varying, descending: false, nulls_first: false }];
            assert!(claims(&[], Some(&order), true).is_empty());
        }
    }

    #[test]
    fn spatial_join_binds_scan_and_join_filters_without_claiming_an_independent_region() {
        use rtdb_plan::{ColumnId, Field, JoinKind, QualifiedTable, Relation, RelationNode, Scan, ScanAccess,
            Schema, TableBinding, TemporalFilter, attach_claims};
        use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, ordered::StructFields};

        let field = |id, name: &str, ty| Field {
            id: ColumnId(id), name: name.into(), data_type: LogicalType::Scalar(ty),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let origin = field(1, "origin", ScalarType::Binary);
        let district = field(2, "district", ScalarType::I64);
        let left = Arc::new(Relation::empty(Schema::new(vec![origin.clone(), district.clone()]).unwrap()));
        let shape = field(3, "shape", ScalarType::Binary);
        let zone = field(4, "district", ScalarType::I64);
        let level = field(5, "level", ScalarType::I64);
        let columns = vec![shape.clone(), zone.clone(), level.clone()];
        let table = QualifiedTable { database: "rtdb".into(), table: TableRef::new("public", "places") };
        let declaration = IndexDeclaration {
            table: table.table.clone(), name: "geo".into(), kind: SPATIAL_KIND, columns: vec!["shape".into()],
            partition_columns: vec!["district".into(), "level".into()], generation: 1, spec: vec![],
        };
        let declarations = BTreeMap::from([(table.clone(), vec![declaration])]);
        let independent = Expr::call(ScalarId::StDWithin, vec![
            shape.expression(), Expr::Parameter { index: 0, data_type: origin.data_type.clone() }, Expr::Literal(Value::I64(10)),
        ]).unwrap();
        let fixed = Expr::binary(BinaryOp::Eq, level.expression(), Expr::Literal(Value::I64(7)));
        let right = Arc::new(Relation::scan(Scan {
            table: TableBinding::new(table, None,
                columns.iter().map(|field| (field.name.clone(), field.data_type.clone())).collect::<StructFields<_>>()),
            columns, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![independent, fixed],
            nullness: Default::default(), includes_expired: false,
        }).unwrap());
        let plan = |condition| {
            let join = Relation::join(left.clone(), right.clone(), JoinKind::Inner, Some(condition)).unwrap();
            attach_claims(Arc::new(join), &[&SpatialClaimProvider], &declarations).unwrap()
        };
        let key = Expr::binary(BinaryOp::Eq, zone.expression(), district.expression());
        assert!(matches!(plan(key.clone()).node(), RelationNode::Join { .. }));
        let probe = Expr::call(ScalarId::SpatialMatch, vec![
            origin.expression(), shape.expression(), Expr::Literal(Value::Utf8("contains".into())),
        ]).unwrap();
        let joined = plan(Expr::binary(BinaryOp::And, key, probe));
        let RelationNode::Apply { dependent, arguments, .. } = joined.node() else { panic!() };
        assert_eq!(arguments, &[(1, origin.expression()), (2, district.expression())]);
        let RelationNode::Scan(scan) = dependent.node() else { panic!() };
        assert_eq!(scan.predicates.len(), 3);
        let payload = SpatialClaimPayload::decode(&scan.access.claim().unwrap().payload, 2).unwrap();
        assert_eq!(payload.region, Region::Tagged(Fixed::Parameter(ParameterIndex(1))));
        assert_eq!(payload.operation, Fixed::Literal(SpatialLiteral::Text("within".into())));
        let parameters = BoundParameters::bind(&[], vec![Value::Null, Value::Null, Value::I64(3)]).unwrap();
        assert_eq!(payload.bind_filters(&parameters).unwrap(), [vec![AtomRef::Integer(3)], vec![AtomRef::Integer(7)]]);
    }

    #[test]
    fn null_probes_and_scalar_refusals_never_open_postings() {
        use rtdb_index::{router::CommittedRouter, section::SectionKey};
        use rtdb_plan::index_read::{HeldSections, ReadCharge, SectionCapture};
        use rtdb_storage_encoding::coord::Version;
        use rtdb_value::timestamp::Timestamp;

        struct NoPostings(Arc<MemoryBudget>);
        #[async_trait]
        impl SectionCapture for NoPostings {
            fn version(&self) -> Version { panic!() }
            fn recorded_time(&self) -> Option<Timestamp> { panic!() }
            fn has_overlays(&self) -> bool { panic!() }
            fn is_home(&self, _: &TableRef) -> bool { panic!() }
            fn section_key(&self, _: &IndexDeclaration, _: usize) -> Result<SectionKey> { panic!() }
            async fn sections(&self, _: &IndexDeclaration, _: usize, _: &KeyRange) -> Result<Box<dyn HeldSections>> { panic!() }
            async fn router_sections(&self, _: &IndexDeclaration, _: &CommittedRouter) -> Result<Box<dyn HeldSections>> { panic!() }
            fn admission(&self) -> Result<Box<dyn ReadCharge>> { rtdb_query_scan::side_index::read_charge(&self.0) }
            async fn routers(&self) -> Result<(Vec<CommittedRouter>, Box<dyn ReadCharge>)> { panic!() }
        }

        let partition = NoPostings(MemoryBudget::new(32 << 20));
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "places"), name: "geo".into(), kind: SPATIAL_KIND,
            columns: vec!["shape".into()], partition_columns: vec![], generation: 1, spec: vec![],
        };
        let target = Fixed::Parameter(ParameterIndex(0));
        let limit = Fixed::Parameter(ParameterIndex(1));
        let tagged = Region::Tagged(target.clone());
        let payload = |region, radius| SpatialClaimPayload {
            region, operation: Fixed::Literal(SpatialLiteral::Text("within_distance".into())),
            radius: Some(radius), filters: vec![],
        };
        let read = |payload: &SpatialClaimPayload, probe, radius| {
            let parameters = BoundParameters::bind(&[], vec![probe, radius]).unwrap();
            let context = PartitionReadContext {
                partition: &partition, parameters: &parameters, memory: &partition.0, population: IndexPopulation::Residual(None),
                bounds: TemporalBounds::default(), cancelled: Arc::new(|| false), text_scorer: None,
            };
            let claim = claim(&declaration, ClaimShape::Narrow, 25, payload.encode());
            futures::executor::block_on(SpatialReader.read(&claim, &declaration, &context)).unwrap()
        };
        let point = Value::Binary(GeometryInput::Point([0., 0.]).encode(&mut GeometryWork::default()).unwrap());
        let within = payload(tagged.clone(), Radius::DWithin(limit.clone()));
        let comparison = payload(tagged.clone(), Radius::Comparison(limit.clone()));
        let named = payload(tagged, Radius::Match(limit.clone()));
        for test in [&within, &comparison, &named] {
            for null in [Value::Null, Value::Undefined] {
                assert!(matches!(read(test, null, Value::I64(1)), IndexAnswer::Candidates(ids) if ids.is_empty()));
            }
            assert!(matches!(read(test, point.clone(), Value::F64(f64::NAN)), IndexAnswer::Primary));
            assert!(matches!(read(test, Value::Binary(vec![9]), Value::I64(1)), IndexAnswer::Primary));
        }
        assert!(matches!(read(&within, point.clone(), Value::Null), IndexAnswer::Candidates(ids) if ids.is_empty()));
        assert!(matches!(read(&named, point.clone(), Value::Null), IndexAnswer::Primary));
        for test in [&within, &named] {
            assert!(matches!(read(test, point.clone(), Value::I64(-1)), IndexAnswer::Primary));
        }
        for radius in [Value::Null, Value::I64(-1)] {
            let parameters = BoundParameters::bind(&[], vec![point.clone(), radius]).unwrap();
            assert_eq!(cover(&comparison, &parameters, &partition.0).unwrap(), Cover::Ranges(vec![]));
        }
        let wkt = payload(Region::Wkb(Constructor::Text(target)), Radius::DWithin(limit));
        assert!(matches!(read(&wkt, Value::Utf8("bad".into()), Value::Null), IndexAnswer::Primary));
    }

    #[test]
    fn wkb_probes_bind_raw_bytes_and_leave_constructor_failures_for_sql() {
        use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind};
        let raw = Geometry::new(Kind::Point, Coords::Point([179., 5.]), GeometrySpace::wgs84_xy()).wkb();
        let tagged = SpatialValue::Geometry(&raw).encode().unwrap();
        let memory = MemoryBudget::new(32 << 20);
        let probe = |region| SpatialClaimPayload {
            region, operation: Fixed::Literal(SpatialLiteral::Text("intersects".into())), radius: None, filters: vec![],
        };
        let literal = probe(Region::Tagged(Fixed::Literal(SpatialLiteral::Binary(tagged))));
        let expected = cover(&literal, &BoundParameters::empty(), &memory).unwrap();
        assert!(matches!(&expected, Cover::Ranges(ranges) if !ranges.is_empty()));
        let target = Expr::call(ScalarId::StGeomFromWkb, vec![Expr::Literal(Value::Binary(raw.clone()))]).unwrap();
        let wrapped = probe(Region::of(&target).unwrap());
        assert_eq!(cover(&wrapped, &BoundParameters::empty(), &memory).unwrap(), expected);
        let parameter = probe(Region::Wkb(Constructor::Raw(Fixed::Parameter(ParameterIndex(0)))));
        let payload = SpatialClaimPayload::decode(&parameter.encode(), 0).unwrap();
        let bind = |value| BoundParameters::bind(&[], vec![value]).unwrap();
        assert_eq!(cover(&payload, &bind(Value::Binary(raw)), &memory).unwrap(), expected);
        for bad in [Value::Binary(vec![9]), Value::Null, Value::Binary(vec![])] {
            let expected = if bad == Value::Null { Cover::Empty } else { Cover::Primary };
            assert_eq!(cover(&payload, &bind(bad), &memory).unwrap(), expected);
        }
    }

    #[test]
    fn constructor_probes_bind_literals_and_parameters_after_claim_decoding() {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

        let memory = MemoryBudget::new(32 << 20);
        for (id, args, expected) in [
            (ScalarId::StGeomFromText, vec![Value::Utf8("POINT(-0.1 40)".into())], GeometryInput::Point([-0.1, 40.])),
            (ScalarId::StGeomFromGeoJson, vec![Value::Utf8(r#"{"type":"Point","coordinates":[-0.1,40]}"#.into())],
                GeometryInput::Point([-0.1, 40.])),
            (ScalarId::StMakePoint, vec![Value::F64(-0.1), Value::I64(40)], GeometryInput::Point([-0.1, 40.])),
            (ScalarId::StMakeEnvelope, vec![170, 30, -170, 40].into_iter().map(Value::I64).collect(),
                GeometryInput::Envelope([170., 30., -170., 40.])),
        ] {
            let bytes = expected.encode(&mut GeometryWork::default()).unwrap();
            let make = |region| SpatialClaimPayload {
                region, operation: Fixed::Literal(SpatialLiteral::Text("intersects".into())), radius: None, filters: vec![],
            };
            let tagged = make(Region::Tagged(Fixed::Literal(SpatialLiteral::Binary(bytes))));
            let expected = cover(&tagged, &BoundParameters::empty(), &memory).unwrap();
            for constants in [false, true] {
                let inputs = args.iter().enumerate().map(|(index, arg)| {
                    if constants { return Expr::Literal(arg.clone()); }
                    let ty = if matches!(arg, Value::Utf8(_)) { ScalarType::Utf8 } else { ScalarType::F64 };
                    Expr::Parameter { index, data_type: LogicalType::Scalar(ty) }
                }).collect();
                let call = Expr::call(id, inputs).unwrap();
                let payload = make(Region::of(&call).unwrap());
                let decoded = SpatialClaimPayload::decode(&payload.encode(), 0).unwrap();
                assert_eq!(payload, decoded);
                let parameters = BoundParameters::bind(&[], args.clone()).unwrap();
                assert_eq!(cover(&decoded, &parameters, &memory).unwrap(), expected);
                if !constants {
                    for bad in [Value::Null, Value::Utf8("bad".into()), Value::F64(181.)] {
                        let expected = if bad == Value::Null { Cover::Empty } else { Cover::Primary };
                        let parameters = BoundParameters::bind(&[], vec![bad; args.len()]).unwrap();
                        assert_eq!(cover(&decoded, &parameters, &memory).unwrap(), expected);
                    }
                }
            }
        }
        assert!(SpatialClaimPayload::decode(&[4, 0, 1, 5], 0).is_err());
    }

    #[test]
    fn spatial_cover_seeks_only_covered_cells_and_residuals() {
        use rtdb_index::{projection::VersionId, section::{EraseMask, Section, Sign, Summary, ValidSlice}};
        use rtdb_storage_encoding::index_key::ordered_bytes;

        let posting = |place: &[u8], iid, cell: Option<i64>| {
            let version = VersionId { iid: [iid; 16], system_from: 10, version: 0, ordinal: 1 };
            let mut key = ordered_component(place);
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
                rtdb_format_keys::errors::INVALID_SPATIAL_PARTITION,
            );
        }
    }

    #[test]
    fn spatial_claim_payloads_round_trip_literals_parameters_and_an_optional_radius() {
        let within = SpatialClaimPayload {
            region: Region::Tagged(Fixed::Literal(SpatialLiteral::Binary(vec![0, 1, 2]))),
            operation: Fixed::Literal(SpatialLiteral::Text("within_distance".into())),
            radius: Some(Radius::Match(Fixed::Parameter(ParameterIndex(3)))),
            filters: vec![vec![], vec![Fixed::Literal(Atom::Text("east".into())), Fixed::Parameter(ParameterIndex(1))]],
        };
        assert_eq!(SpatialClaimPayload::decode(&within.encode(), 2).unwrap(), within);
        assert!(SpatialClaimPayload::decode(&within.encode(), 1).is_err());
        let mut truncated = within.encode();
        truncated.pop();
        assert!(SpatialClaimPayload::decode(&truncated, 2).is_err());
        assert!(within.bind_filters(&BoundParameters::empty()).is_err());
        let intersects = SpatialClaimPayload {
            region: Region::Tagged(Fixed::Parameter(ParameterIndex(0))),
            operation: Fixed::Literal(SpatialLiteral::Text("intersects".into())),
            radius: None,
            filters: vec![],
        };
        assert_eq!(SpatialClaimPayload::decode(&intersects.encode(), 0).unwrap(), intersects);
        assert!(SpatialClaimPayload::decode(&intersects.encode(), 1).is_err());
        let mut extended = intersects.encode();
        encode_operand(&intersects.operation, &mut extended);
        assert!(SpatialClaimPayload::decode(&extended, 0).is_err());
        assert!(SpatialClaimPayload::decode(&[], 0).is_err());
        assert!(SpatialClaimPayload::decode(&[1, 9], 0).is_err());
    }
}

#[cfg(test)]
mod geometry_tests;
