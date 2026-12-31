//! The shared codec between `rtdb.v1.tables` and the portable typed data plane.

use rtdb_schema::model::ColumnRules;
use rtdb_changes::interest::{ChangeProjection, Selection};
use rtdb_read::filter::{
    IndexedMembership, MembershipInterval, MembershipIntervalSet, MembershipRegistry, MembershipSelector,
    KeySource, KeyInputs,
};
use rtdb_index::projection::RouterScheme;
use rtdb_index::total::Overflow;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_read::read::{CursorCut, CursorCuts, Described, DescribedStage, Read, StageFailure};
use rtdb_submit::submit::Mutation;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use prost::Message;
use rtdb_read::{
    filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect},
    query::{Group, MAX_STAGED_BYTES, MAX_STAGED_EDITS, MAX_WKB_BYTES, Measure, Nearness, Projection, Query, RankedCursor, RankedPosition, ReadFootprint, Shape, SpatialArea, SpatialRelation, Staged, FuseComponent, FuseRank, JoinLeft, JoinRight, MAX_FUSE_COMPONENTS, VectorServed},
};
use rtdb_schema::model::{ColumnDef, ColumnType, F32, F64, FieldType, IndexDef, IndexKind, MAX_KEY_BYTES, Row, TableDef, TableName, ValidTime, Value};
use {rtdb_storage_encoding::{coord::{Cut, Version}, id::Iid}, rtdb_value::error::{ConflictKind, Kind}, rtdb_domain::scope::ScopeTagColumn};
use rtdb_storage_encoding::reach::limit_of;
use rtdb_wire::status::Status;

use crate::{
    carried::{self, series_span, span_message, FootprintRow, SelectorRow, SpanForm, TotalForm}, v1::tables as proto, status::{field_refused, invalid_request_status},
    told::field::present, typed_step as step,
};

pub mod analytical;
pub mod append;
pub mod table_versions;
pub mod rows;
pub mod changes;
pub mod outcome;
pub mod work;
mod retention;
mod series;
mod answer;
pub mod read_admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod comparison_step;
mod encode;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_frame;
mod submit;
pub mod submit_stream;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_stream_step;
mod reply_bytes;
mod wire_ipc;
pub use answer::{
    DecodedAnswer, answer, answer_to_wire, columnar_answer_to_wire, footprint_from_wire,
    ranked_footprint, ranked_page_meta_from_wire, sealed_answer_to_wire, vector_served,
};
pub use encode::{filter_to_wire, guard_to_wire, predicate_to_wire, query_to_wire, selection_to_wire};
pub use submit::{incarnation, submit_for_incarnation, retry_key_from_wire, retry_key_to_wire, submit_to_wire};
pub use rtdb_storage_encoding::coord::SpeculativeGeneration;

/// The cut selected by a typed Data Read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadAt {
    Head,
    Exact(u64),
    AtLeast(u64),
    Speculative,
}

impl ReadAt {
    pub fn from_wire(at: Option<&crate::v1::query_request::Selector>) -> Result<Self, Status> {
        use crate::v1::query_request::Selector;
        Ok(match at {
            None => Self::Head,
            Some(Selector::At(position)) => Self::Exact(*position),
            Some(Selector::MinCut(position)) => Self::AtLeast(*position),
            Some(Selector::Speculative(_)) => Self::Speculative,
            Some(Selector::Latest(_) | Selector::AsOfMicros(_)) => return Err(invalid("a statement selector requires a statement")),
        })
    }

    pub fn to_wire(self) -> Option<crate::v1::query_request::Selector> {
        use crate::v1::query_request::Selector;
        match self {
            Self::Head => None,
            Self::Exact(position) => Some(Selector::At(position)),
            Self::AtLeast(position) => Some(Selector::MinCut(position)),
            Self::Speculative => Some(Selector::Speculative(proto::Empty {})),
        }
    }

    pub fn exact(self) -> Option<u64> {
        if let Self::Exact(position) = self { Some(position) } else { None }
    }

    pub fn at_least(self) -> Option<u64> {
        if let Self::AtLeast(position) = self { Some(position) } else { None }
    }
}

/// The position and generation of the speculative head that answered a typed read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpeculativeReadHeader {
    pub generation: SpeculativeGeneration,
    pub position: u64,
}

impl TryFrom<&proto::SpeculativeReadHeader> for SpeculativeReadHeader {
    type Error = Status;

    fn try_from(header: &proto::SpeculativeReadHeader) -> Result<Self, Status> {
        Ok(Self {
            generation: speculative_generation(header.generation.as_ref().ok_or_else(|| invalid("missing speculative generation"))?)?,
            position: header.position,
        })
    }
}

pub fn speculative_generation(wire: &proto::SpeculativeGeneration) -> Result<SpeculativeGeneration, Status> {
    Ok(SpeculativeGeneration {
        incarnation: wire.incarnation.as_ref().try_into().map_err(|_| invalid("a speculative incarnation holds 16 bytes"))?,
        generation: wire.generation,
    })
}

pub fn speculative_generation_to_wire(generation: SpeculativeGeneration) -> proto::SpeculativeGeneration {
    proto::SpeculativeGeneration { incarnation: Bytes::copy_from_slice(&generation.incarnation), generation: generation.generation }
}


fn invalid(message: &'static str) -> Status {
    invalid_request_status(message)
}

pub fn table(table: Option<&proto::Table>) -> Result<TableName, Status> {
    let table = table.ok_or_else(|| invalid("missing typed table"))?;
    TableName::new(&table.schema, &table.name).ok_or_else(|| invalid("a typed table is <schema>.<name>, both lowercase identifiers, outside the reserved schemas"))
}

pub use crate::table_name::table_to_wire;

fn table_reference(table: &rtdb_storage_encoding::id::TableRef) -> proto::Table {
    proto::Table { schema: table.schema.clone(), name: table.table.clone() }
}

pub fn coverage_to_wire(coverage: SectionCoverage) -> proto::SectionCoverage {
    proto::SectionCoverage { held: Some(coverage.held), missing: Some(coverage.missing), owners: Some(coverage.owners) }
}

pub fn coverage(wire: &proto::SectionCoverage) -> Result<SectionCoverage, Status> {
    Ok(SectionCoverage {
        held: present("coverage.held", wire.held).map_err(field_refused)?,
        missing: present("coverage.missing", wire.missing).map_err(field_refused)?,
        owners: present("coverage.owners", wire.owners).map_err(field_refused)?,
    })
}

pub fn describe_to_wire(table: &TableName) -> proto::Query {
    proto::Query {
        predicate: None,
        shape: Some(proto::query::Shape::Describe(proto::Describe { table: Some(table_to_wire(table)) })),
        staged: None,
        section_after: None,
    }
}

fn decode_described_stage(stage: &proto::described::IndexBuild) -> Result<DescribedStage, Status> {
    let identity = stage.identity.as_ref().try_into().map_err(|_| invalid("a staged index identity must hold 32 bytes"))?;
    let definition_digest = stage.definition_digest.as_ref().try_into().map_err(|_| invalid("a definition digest must hold 32 bytes"))?;
    let coverage = coverage(stage.coverage.as_ref().ok_or_else(|| invalid("missing stage coverage"))?)?;
    let failure = match step::stage_failure_shape(stage.stall_code.is_some(), stage.stall_row.is_some()) {
        step::StageFailureShape::None => None,
        step::StageFailureShape::Waits => Some(StageFailure::Waits { code: stage.stall_code.clone().ok_or_else(|| invalid("missing stage stall code"))? }),
        step::StageFailureShape::Final => Some(StageFailure::Final {
            code: stage.stall_code.clone().ok_or_else(|| invalid("missing stage stall code"))?,
            row: stage.stall_row.as_deref().ok_or_else(|| invalid("missing stage stall row"))?.try_into().map(Iid).map_err(|_| invalid("a failed stage's row must hold 16 bytes"))?,
        }),
        step::StageFailureShape::InvalidRowWithoutCode => return Err(invalid("a failed stage names a row without a code")),
    };
    Ok(DescribedStage {
        name: stage.name.clone(), identity, definition_digest, declared_at_micros: stage.declared_at_micros,
        coverage, failure,
    })
}

pub fn described(wire: &proto::Described) -> Result<Described, Status> {
    let DecodedDefinition { def, uncovered_fields, .. } = definition(wire.def.as_ref().ok_or_else(|| invalid("missing described definition"))?)?;
    let staged = wire.staged.iter().map(decode_described_stage).collect::<Result<_, Status>>()?;
    Ok(Described { def, uncovered_fields, added: wire.added.iter().map(|(name, position)| (name.clone(), *position)).collect(), staged })
}

pub fn described_to_wire(answer: &Described) -> proto::Described {
    proto::Described {
        def: Some(definition_with_coverage_to_wire(&answer.def, None, &answer.uncovered_fields)),
        added: answer.added.iter().map(|(name, position)| (name.clone(), *position)).collect(),
        staged: answer.staged.iter().map(described_stage_to_wire).collect(),
    }
}

fn described_stage_to_wire(stage: &DescribedStage) -> proto::described::IndexBuild {
    proto::described::IndexBuild {
        name: stage.name.clone(),
        identity: Bytes::copy_from_slice(&stage.identity),
        definition_digest: Bytes::copy_from_slice(&stage.definition_digest),
        declared_at_micros: stage.declared_at_micros,
        coverage: Some(coverage_to_wire(stage.coverage)),
        stall_code: stage.failure.as_ref().map(|failure| failure.code().to_owned()),
        stall_row: match &stage.failure {
            Some(StageFailure::Final { row, .. }) => Some(Bytes::copy_from_slice(&row.0)),
            Some(StageFailure::Waits { .. }) | None => None,
        },
    }
}

fn decode_decimal_value(decimal: &proto::typed_value::Decimal) -> Result<Value, Status> {
    let unscaled = i128::from_be_bytes(decimal.unscaled.as_ref().try_into().map_err(|_| invalid("a decimal coefficient must hold 16 bytes"))?);
    let scale = present("decimal.scale", decimal.scale).map_err(field_refused)?;
    Value::decimal(unscaled, scale).ok_or_else(|| invalid("a decimal coefficient or scale exceeds Decimal128 precision"))
}

fn decode_value_leaf(wire: &proto::typed_value::Value) -> Result<Value, Status> {
    use proto::typed_value::Value as Wire;
    Ok(match wire {
        Wire::Point(point) => match (point.lon, point.lat) {
            (Some(lon), Some(lat)) => Value::Point { lon: F64(lon), lat: F64(lat) },
            _ => return Err(invalid("a point must hold a longitude and a latitude")),
        },
        Wire::Geometry(wkb) => Value::Geometry(wkb.to_vec()),
        Wire::List(list) => Value::List(list.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?),
        Wire::Struct(wire) => {
            let fields: BTreeMap<_, _> =
                wire.fields.iter().map(|field| Ok((field.name.clone(), value(field.value.as_ref())?))).collect::<Result<_, Status>>()?;
            if !step::decoded_entries_unique(fields.len(), wire.fields.len()) { return Err(invalid("a struct value names a field twice")); }
            Value::Struct(fields)
        }
        _ => return Err(invalid("missing typed value")),
    })
}

fn decode_composite_value(wire: &proto::typed_value::Value) -> Result<Value, Status> {
    use proto::typed_value::Value as Wire;
    Ok(match wire {
        Wire::TimestampMicros(v) => Value::Timestamp(*v),
        Wire::Id(v) => Value::Id(v.to_vec()),
        Wire::Vector(vector) => Value::Vector(vector.values.iter().map(|item| F32(*item)).collect()),
        Wire::Decimal(decimal) => decode_decimal_value(decimal)?,
        other => decode_value_leaf(other)?,
    })
}

pub fn value(wire: Option<&proto::TypedValue>) -> Result<Value, Status> {
    use proto::typed_value::Value as Wire;
    let raw = wire.and_then(|value| value.value.as_ref()).ok_or_else(|| invalid("missing typed value"))?;
    Ok(match raw {
        Wire::Null(_) => Value::Null,
        Wire::Bool(v) => Value::Bool(*v),
        Wire::Int64(v) => Value::Int64(*v),
        Wire::Float64(v) => Value::Float64(F64(*v)),
        Wire::Utf8(v) => Value::Utf8(v.clone()),
        Wire::Binary(v) => Value::Binary(v.to_vec()),
        other => decode_composite_value(other)?,
    })
}

fn scalar_composite_to_wire(value: &Value) -> Option<proto::typed_value::Value> {
    use proto::typed_value::{self as wire, Value as Wire};
    Some(match value {
        Value::Timestamp(v) => Wire::TimestampMicros(*v),
        Value::Id(v) => Wire::Id(Bytes::copy_from_slice(v)),
        Value::Decimal { scale, unscaled } => Wire::Decimal(wire::Decimal {
            unscaled: Bytes::copy_from_slice(&unscaled.to_be_bytes()), scale: Some(u32::from(*scale)),
        }),
        Value::Vector(vector) => Wire::Vector(wire::Vector { values: vector.iter().map(|F32(item)| *item).collect() }),
        Value::Point { lon: F64(lon), lat: F64(lat) } => Wire::Point(wire::Point { lon: Some(*lon), lat: Some(*lat) }),
        _ => return None,
    })
}

fn composite_value_to_wire(value: &Value) -> proto::typed_value::Value {
    use proto::typed_value::{self as wire, Value as Wire};
    if let Some(encoded) = scalar_composite_to_wire(value) { return encoded; }
    match value {
        Value::Geometry(wkb) => Wire::Geometry(Bytes::copy_from_slice(wkb)),
        Value::List(values) => Wire::List(wire::Values { values: values.iter().map(value_to_wire).collect() }),
        Value::Struct(fields) => Wire::Struct(wire::Fields {
            fields: fields.iter().map(|(name, value)| wire::Field { name: name.clone(), value: Some(value_to_wire(value)) }).collect(),
        }),
        _ => Wire::Null(proto::Empty {}),
    }
}

pub fn value_to_wire(value: &Value) -> proto::TypedValue {
    use proto::typed_value::Value as Wire;
    let value = match value {
        Value::Null => Wire::Null(proto::Empty {}),
        Value::Bool(v) => Wire::Bool(*v),
        Value::Int64(v) => Wire::Int64(*v),
        Value::Float64(F64(v)) => Wire::Float64(*v),
        Value::Utf8(v) => Wire::Utf8(v.clone()),
        Value::Binary(v) => Wire::Binary(Bytes::copy_from_slice(v)),
        other => composite_value_to_wire(other),
    };
    proto::TypedValue { value: Some(value) }
}

fn decode_composite_column_type(ty: &proto::column_type::Type) -> Result<ColumnType, Status> {
    use proto::column_type::Type;
    Ok(match ty {
        Type::Decimal(decimal) => ColumnType::decimal(decimal.precision, present("decimal.scale", decimal.scale).map_err(field_refused)?)
            .ok_or_else(|| invalid("a decimal column requires 1 to 38 digits and scale at most precision"))?,
        Type::Vector(vector) => ColumnType::Vector { dims: u16::try_from(vector.dims).map_err(|_| invalid("a vector is too wide"))? },
        Type::Point(_) => ColumnType::Point,
        Type::Geometry(_) => ColumnType::Geometry,
        Type::List(element) => ColumnType::List(Box::new(column_type(Some(element))?)),
        Type::Struct(fields) => ColumnType::Struct(fields.fields.iter().map(|field| Ok(FieldType {
            name: field.name.clone(),
            ty: column_type(field.r#type.as_ref())?,
            nullable: present("field.nullable", field.nullable).map_err(field_refused)?,
        })).collect::<Result<_, Status>>()?),
        _ => return Err(invalid("missing typed column type")),
    })
}

pub fn column_type(ty: Option<&proto::ColumnType>) -> Result<ColumnType, Status> {
    use proto::column_type::Type;
    let raw = ty.and_then(|ty| ty.r#type.as_ref()).ok_or_else(|| invalid("missing typed column type"))?;
    Ok(match raw {
        Type::Bool(_) => ColumnType::Bool,
        Type::Int64(_) => ColumnType::Int64,
        Type::Float64(_) => ColumnType::Float64,
        Type::Utf8(_) => ColumnType::Utf8,
        Type::Binary(_) => ColumnType::Binary,
        Type::Timestamp(_) => ColumnType::Timestamp,
        Type::Id(_) => ColumnType::Id,
        other => decode_composite_column_type(other)?,
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDefinition {
    pub def: TableDef,
    pub visibility: Option<ScopeTagColumn>,
    pub uncovered_fields: std::collections::BTreeSet<String>,
}

fn decode_column_def(column: &proto::ColumnDef) -> Result<ColumnDef, Status> {
    let ty = column_type(column.r#type.as_ref())?;
    let backfill = column.backfill.as_ref().map(|backfill| value(Some(backfill))).transpose()?
        .filter(|backfill| *backfill != Value::Null);
    if backfill.as_ref().is_some_and(|backfill| !ty.admits(backfill)) {
        return Err(invalid("a column backfill does not fit its column"));
    }
    let nullable = present("column.nullable", column.nullable).map_err(field_refused)?;
    Ok(ColumnDef { name: column.name.clone(), ty, nullable, backfill })
}

fn vector_options_empty(index: &proto::IndexDef) -> bool {
    index.vector_filter_fields.is_empty() && index.vector_recall.is_none()
        && index.vector_model.is_none() && index.vector_router == 0
}

fn check_index_options(index: &proto::IndexDef, kind: &proto::index_def::Kind) -> Result<(), Status> {
    use proto::index_def::Kind;
    match step::index_options_consistent(
        matches!(kind, Kind::Text(_)), index.text_filter_fields.is_empty(),
        matches!(kind, Kind::Vector(_)), vector_options_empty(index),
        matches!(kind, Kind::Spatial(_)), index.spatial_filter_fields.is_empty(),
    ) {
        step::IndexOptionsVerdict::Valid => Ok(()),
        step::IndexOptionsVerdict::RequiresText => Err(invalid("text filter fields require a text index")),
        step::IndexOptionsVerdict::RequiresVector => Err(invalid("vector options require a vector index")),
        step::IndexOptionsVerdict::RequiresSpatial => Err(invalid("spatial filter fields require a spatial index")),
    }
}

fn decode_total_policies(on_expire: Option<i32>, overflow: Option<i32>) -> Result<(rtdb_schema::model::OnExpire, Overflow), Status> {
    let on_expire = match proto::index_def::total::OnExpire::try_from(present("total.on_expire", on_expire).map_err(field_refused)?) {
        Ok(proto::index_def::total::OnExpire::Drop) => rtdb_schema::model::OnExpire::Drop,
        Ok(proto::index_def::total::OnExpire::Fold) => rtdb_schema::model::OnExpire::Fold,
        Err(_unknown) => return Err(invalid("a total requires a recognized expiry policy")),
    };
    let overflow = match proto::Overflow::try_from(present("total.overflow", overflow).map_err(field_refused)?) {
        Ok(proto::Overflow::Refuse) => Overflow::Refuse,
        Ok(proto::Overflow::Clamp) => Overflow::Clamp,
        Err(_unknown) => return Err(invalid("a total requires a recognized overflow policy")),
    };
    Ok((on_expire, overflow))
}

fn decode_total_index_kind(total: &proto::index_def::Total) -> Result<IndexKind, Status> {
    let TotalForm { keeps_erased, overflow, on_expire, bound } = carried::total(total);
    let (on_expire, overflow) = decode_total_policies(on_expire, overflow)?;
    Ok(IndexKind::Total {
        group_by: total.group_by.clone(), sums: total.sums.clone(),
        keeps_erased: present("total.keeps_erased", keeps_erased).map_err(field_refused)?,
        bound: limit_of("total.limit", bound).map_err(field_refused)?.map(|bound| {
            let max = present("total.bound.max", bound.max).map_err(field_refused)?;
            Ok::<_, Status>(rtdb_schema::model::TotalBound::new(bound.sum.clone(), max, bound.scope.clone()))
        }).transpose()?,
        on_expire, overflow,
    })
}

fn decode_index_def(index: &proto::IndexDef) -> Result<IndexDef, Status> {
    use proto::index_def::Kind;
    let kind = index.kind.as_ref().ok_or_else(|| invalid("missing typed index kind"))?;
    check_index_options(index, kind)?;
    let kind = match kind {
        Kind::Ordered(ordered) => IndexKind::Ordered { columns: ordered.columns.clone() },
        Kind::Total(total) => decode_total_index_kind(total)?,
        Kind::Text(column) => IndexKind::Text {
            column: column.clone(),
            analyzer: index.text_analyzer.clone().map(TryInto::try_into).transpose()
                .map_err(|_: String| invalid("unknown typed text analyzer"))?.map_or_else(Default::default, |a| a),
            filter_fields: index.text_filter_fields.clone(),
        },
        Kind::Vector(column) => IndexKind::Vector {
            column: column.clone(), filter_fields: index.vector_filter_fields.clone(), recall: index.vector_recall.map(F64),
            model: index.vector_model.clone(),
            router: match proto::VectorRouter::try_from(index.vector_router) {
                Ok(proto::VectorRouter::LearnedPerPartition) => RouterScheme::LearnedPerPartition,
                _ => return Err(invalid("a vector index requires a recognized router scheme")),
            },
        },
        Kind::Spatial(column) => IndexKind::Spatial {
            column: column.clone(), filter_fields: index.spatial_filter_fields.clone(),
        },
    };
    Ok(IndexDef { name: index.name.clone(), kind })
}

pub fn definition(def: &proto::TableDef) -> Result<DecodedDefinition, Status> {
    use proto::table_def::VisibleBy;
    let visibility = match present("definition.visible_by", def.visible_by.as_ref()).map_err(field_refused)? {
        VisibleBy::Visibility(vis) => Some(ScopeTagColumn { column: vis.column.clone() }),
        VisibleBy::NoneNamed(_) => None,
    };
    let uncovered_fields: std::collections::BTreeSet<_> = def.uncovered_fields.iter().cloned().collect();
    if !step::decoded_entries_unique(uncovered_fields.len(), def.uncovered_fields.len()) { return Err(invalid("duplicate uncovered field")); }
    let def = TableDef {
        table: table(def.table.as_ref())?,
        columns: def.columns.iter().map(decode_column_def).collect::<Result<_, Status>>()?,
        indexes: def.indexes.iter().map(decode_index_def).collect::<Result<_, Status>>()?,
        valid_mode: present("definition.valid_mode", def.valid_mode).map_err(field_refused)?.try_into().map_err(invalid)?,
        expires: present("definition.expires", def.expires).map_err(field_refused)?,
        primary_key: def.primary_key.clone(),
        partition_by: def.partition_by.clone(),
    };
    def.validate().map_err(|_| invalid("an invalid typed table definition"))?;
    Ok(DecodedDefinition { def, visibility, uncovered_fields })
}

pub fn definition_to_wire(def: &TableDef, visibility: Option<&str>) -> proto::TableDef {
    definition_with_coverage_to_wire(def, visibility, &std::collections::BTreeSet::new())
}

fn encode_total_index_kind(
    group_by: &[String], sums: &[String], keeps_erased: bool, overflow: Overflow,
    on_expire: rtdb_schema::model::OnExpire, bound: Option<&rtdb_schema::model::TotalBound>,
) -> proto::index_def::Kind {
    use proto::index_def::{total::Limit, Kind, Total};
    Kind::Total(Total {
        group_by: group_by.to_vec(), sums: sums.to_vec(), keeps_erased: Some(keeps_erased),
        limit: Some(match bound {
            None => Limit::Unbounded(proto::Empty {}),
            Some(bound) => Limit::Bound(proto::index_def::total::Bound {
                sum: bound.sum.clone(), max: Some(bound.max), scope: bound.scope.clone(),
            }),
        }),
        on_expire: Some(match on_expire {
            rtdb_schema::model::OnExpire::Drop => proto::index_def::total::OnExpire::Drop,
            rtdb_schema::model::OnExpire::Fold => proto::index_def::total::OnExpire::Fold,
        } as i32),
        overflow: Some(match overflow {
            Overflow::Refuse => proto::Overflow::Refuse,
            Overflow::Clamp => proto::Overflow::Clamp,
        } as i32),
    })
}

fn encode_index_kind(kind: &IndexKind) -> proto::index_def::Kind {
    use proto::index_def::{Kind, Ordered};
    match kind {
        IndexKind::Ordered { columns } => Kind::Ordered(Ordered { columns: columns.clone() }),
        IndexKind::Total { group_by, sums, keeps_erased, overflow, on_expire, bound } => {
            encode_total_index_kind(group_by, sums, *keeps_erased, *overflow, *on_expire, bound.as_ref())
        }
        IndexKind::Text { column, .. } => Kind::Text(column.clone()),
        IndexKind::Vector { column, .. } => Kind::Vector(column.clone()),
        IndexKind::Spatial { column, .. } => Kind::Spatial(column.clone()),
    }
}

fn encode_index_def(index: &IndexDef) -> proto::IndexDef {
    let mut wire = proto::IndexDef { name: index.name.clone(), kind: Some(encode_index_kind(&index.kind)), ..Default::default() };
    match &index.kind {
        IndexKind::Text { analyzer, filter_fields, .. } => {
            if *analyzer != Default::default() { wire.text_analyzer = Some((*analyzer).into()); }
            wire.text_filter_fields = filter_fields.clone();
        }
        IndexKind::Vector { filter_fields, recall, model, router: RouterScheme::LearnedPerPartition, .. } => {
            wire.vector_filter_fields = filter_fields.clone();
            wire.vector_recall = recall.map(|target| target.0);
            wire.vector_model = model.clone();
            wire.vector_router = proto::VectorRouter::LearnedPerPartition as i32;
        }
        IndexKind::Spatial { filter_fields, .. } => wire.spatial_filter_fields = filter_fields.clone(),
        IndexKind::Ordered { .. } | IndexKind::Total { .. } => {}
    }
    wire
}

pub fn definition_with_coverage_to_wire(def: &TableDef, visibility: Option<&str>, uncovered_fields: &std::collections::BTreeSet<String>) -> proto::TableDef {
    use proto::table_def::VisibleBy;
    proto::TableDef {
        table: Some(table_to_wire(&def.table)),
        columns: def.columns.iter().map(|column| proto::ColumnDef {
            name: column.name.clone(),
            r#type: Some(column_type_to_wire(&column.ty)),
            nullable: Some(column.nullable),
            backfill: column.backfill.as_ref().map(value_to_wire),
        }).collect(),
        indexes: def.indexes.iter().map(encode_index_def).collect(),
        valid_mode: Some(def.valid_mode as i32),
        expires: Some(def.expires),
        visible_by: Some(match visibility {
            Some(column) => VisibleBy::Visibility(proto::table_def::Visibility { column: column.to_owned() }),
            None => VisibleBy::NoneNamed(proto::Empty {}),
        }),
        primary_key: def.primary_key.clone(),
        partition_by: def.partition_by.clone(),
        uncovered_fields: uncovered_fields.iter().cloned().collect(),
    }
}

fn composite_column_type_to_wire(ty: &ColumnType) -> proto::column_type::Type {
    use proto::column_type::{Decimal, Fields, Type, Vector};
    match ty {
        ColumnType::Decimal { precision, scale } => Type::Decimal(Decimal { precision: u32::from(*precision), scale: Some(u32::from(*scale)) }),
        ColumnType::Vector { dims } => Type::Vector(Vector { dims: u32::from(*dims) }),
        ColumnType::Point => Type::Point(proto::Empty {}),
        ColumnType::Geometry => Type::Geometry(proto::Empty {}),
        ColumnType::List(element) => Type::List(Box::new(column_type_to_wire(element))),
        ColumnType::Struct(fields) => Type::Struct(Fields {
            fields: fields.iter().map(|field| proto::FieldType {
                name: field.name.clone(),
                r#type: Some(column_type_to_wire(&field.ty)),
                nullable: Some(field.nullable),
            }).collect(),
        }),
        _ => Type::Bool(proto::Empty {}),
    }
}

fn column_type_to_wire(ty: &ColumnType) -> proto::ColumnType {
    use proto::column_type::Type;
    let ty = match ty {
        ColumnType::Bool => Type::Bool(proto::Empty {}),
        ColumnType::Int64 => Type::Int64(proto::Empty {}),
        ColumnType::Float64 => Type::Float64(proto::Empty {}),
        ColumnType::Utf8 => Type::Utf8(proto::Empty {}),
        ColumnType::Binary => Type::Binary(proto::Empty {}),
        ColumnType::Timestamp => Type::Timestamp(proto::Empty {}),
        ColumnType::Id => Type::Id(proto::Empty {}),
        other => composite_column_type_to_wire(other),
    };
    proto::ColumnType { r#type: Some(ty) }
}

fn column(column: Option<&proto::Column>) -> Result<Column, Status> {
    use proto::column::Column as Wire;
    Ok(match column.and_then(|column| column.column.as_ref()).ok_or_else(|| invalid("missing typed column"))? {
        Wire::Id(_) => Column::Id,
        Wire::Units(_) => Column::Units,
        Wire::ValidFrom(_) => Column::ValidFrom,
        Wire::ValidTo(_) => Column::ValidTo,
        Wire::Expires(_) => Column::Expires,
        Wire::Field(name) => Column::Field(name.clone()),
    })
}

fn order(order: &[proto::OrderKey]) -> Result<Vec<OrderKey>, Status> {
    order.iter().map(|key| Ok(OrderKey {
        column: column(key.column.as_ref())?,
        descending: present("order.descending", key.descending).map_err(field_refused)?,
    })).collect()
}

pub fn keyset(keyset: &proto::Keyset) -> Result<Keyset, Status> {
    Ok(Keyset(keyset.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?))
}

pub fn keyset_to_wire(keyset: &Keyset) -> proto::Keyset {
    proto::Keyset { values: keyset.0.iter().map(value_to_wire).collect() }
}

const _: () = {
    use proto::CompareOp as Wire;
    assert!(Wire::Eq as i32 == 0 && Wire::Ne as i32 == 1);
    assert!(Wire::Lt as i32 == 2 && Wire::Le as i32 == 3);
    assert!(Wire::Gt as i32 == 4 && Wire::Ge as i32 == 5);
};

fn decode_compare_op(raw: Option<i32>) -> Result<Compare, Status> {
    let tag = present("filter.op", raw).map_err(field_refused)?;
    comparison_step::operator(tag).ok_or_else(|| invalid("unknown compare operator"))
}

fn decode_keyset_filter(bound: &proto::filter::KeysetBound) -> Result<Filter, Status> {
    let side = match proto::KeysetSide::try_from(present("filter.side", bound.side).map_err(field_refused)?).map_err(|_| invalid("unknown keyset side"))? {
        proto::KeysetSide::After => KeysetSide::After,
        proto::KeysetSide::Through => KeysetSide::Through,
    };
    Ok(Filter::Keyset { order: order(&bound.order)?, key: keyset(bound.key.as_ref().ok_or_else(|| invalid("missing keyset"))?)?, side })
}

fn key_source(source: &proto::filter::key_in::Source) -> Result<KeySource, Status> {
    use proto::filter::key_in::source::Input;
    match source.input.as_ref().ok_or_else(|| invalid("missing IN source"))? {
        Input::Value(value) => Ok(KeySource::Literal(value.to_vec())),
        Input::Scan(scan) => Ok(KeySource::Indexed {
            output_prefix: scan.output_prefix.to_vec(),
            membership: indexed_membership(scan.query.as_ref().ok_or_else(|| invalid("missing index scan"))?)?,
        }),
        Input::Ranges(ranges) => {
            let query = ranges.query.as_ref().ok_or_else(|| invalid("missing index scan"))?;
            if !step::interval_scan_step(query.group.len(), query.ordered_selector.is_some()) {
                return Err(invalid("an interval scan supplies its bounds once"));
            }
            let intervals = ranges.intervals.iter().map(|interval| {
                let (lower, upper) = membership_bounds(interval.range.as_ref().ok_or_else(invalid_membership_intervals)?)?;
                Ok(MembershipInterval { output_prefix: interval.output_prefix.to_vec(), lower, upper })
            }).collect::<Result<Vec<_>, Status>>()?;
            Ok(KeySource::IndexedIntervals {
                registry: membership_registry(query)?,
                intervals: MembershipIntervalSet::new(intervals).ok_or_else(invalid_membership_intervals)?,
            })
        }
    }
}

fn decode_compound_filter(wire: &proto::filter::Filter) -> Result<Filter, Status> {
    use proto::filter::Filter as Wire;
    let filters = |f: &proto::filter::Filters| f.filters.iter().map(self::filter).collect::<Result<Vec<_>, _>>();
    Ok(match wire {
        Wire::And(all) => Filter::And(filters(all)?),
        Wire::Or(any) => Filter::Or(filters(any)?),
        Wire::Not(inner) => Filter::Not(Box::new(self::filter(inner)?)),
        Wire::KeyIn(set) => {
            let selectors = set.sources.iter().map(key_source).collect::<Result<Vec<_>, Status>>()?;
            Filter::KeyIn {
                union: KeyInputs::new(selectors).ok_or_else(|| invalid("an empty IN expression"))?,
                residual: set.residual.as_ref().map(|op| self::filter(op).map(Box::new)).transpose()?,
            }
        }
        _ => return Err(invalid("missing typed filter")),
    })
}

pub fn filter(filter: &proto::Filter) -> Result<Filter, Status> {
    use proto::filter::Filter as Wire;
    let raw = filter.filter.as_ref().ok_or_else(|| invalid("missing typed filter"))?;
    Ok(match raw {
        Wire::Compare(compare) => Filter::Compare {
            column: column(compare.column.as_ref())?, op: decode_compare_op(compare.op)?, value: value(compare.value.as_ref())?,
        },
        Wire::In(set) => Filter::In {
            column: column(set.column.as_ref())?, values: set.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
        },
        Wire::Prefix(prefix) => Filter::Prefix { column: column(prefix.column.as_ref())?, prefix: value(prefix.prefix.as_ref())? },
        Wire::IsNull(null) => Filter::IsNull(column(Some(null))?),
        Wire::Contains(contains) => Filter::Contains { column: column(contains.column.as_ref())?, value: value(contains.value.as_ref())? },
        Wire::Keyset(bound) => decode_keyset_filter(bound)?,
        Wire::Spatial(spatial) => decode_spatial_filter(spatial)?,
        other => decode_compound_filter(other)?,
    })
}

fn decode_spatial_filter(spatial: &proto::filter::Spatial) -> Result<Filter, Status> {
    use proto::filter::spatial::Area;
    let area = match spatial.area.as_ref().ok_or_else(|| invalid("missing spatial area"))? {
        Area::Within(area) => within(area)?,
        Area::CoveredByBox(area) => covered_by_box(area)?,
        Area::Near(area) => near(area)?,
        Area::NearGeometry(area) => near_geometry(area)?,
        Area::Intersects(area) => intersects(area)?,
        Area::Knn(area) => knn(area)?,
    };
    Ok(Filter::Spatial { column: spatial.column.clone(), area })
}

fn indexed_membership(set: &proto::filter::IndexScan) -> Result<IndexedMembership, Status> {
    use proto::filter::index_scan::OrderedSelector;
    if step::membership_group_conflicts_ordered(set.ordered_selector.is_some(), set.group.is_empty()) {
        return Err(invalid("a membership group cannot accompany a prefix or range"));
    }
    let selector = match &set.ordered_selector {
        None => MembershipSelector::Group(membership_tuple(&set.group)?),
        Some(OrderedSelector::Prefix(prefix)) => MembershipSelector::Prefix(membership_tuple(&prefix.values)?),
        Some(OrderedSelector::Range(range)) => {
            let (lower, upper) = membership_bounds(range)?;
            MembershipSelector::Range { lower, upper }
        }
    };
    Ok(IndexedMembership { registry: membership_registry(set)?, selector })
}

fn membership_tuple(values: &[proto::TypedValue]) -> Result<Vec<Value>, Status> {
    values.iter().map(|item| value(Some(item))).collect()
}

fn membership_bounds(range: &proto::filter::index_scan::OrderedRange) -> Result<(Option<Vec<Value>>, Option<Vec<Value>>), Status> {
    let lower = range.lower.as_ref().map(|bound| membership_tuple(&bound.values)).transpose()?;
    let upper = range.upper.as_ref().map(|bound| membership_tuple(&bound.values)).transpose()?;
    Ok((lower, upper))
}

fn invalid_membership_intervals() -> Status {
    use crate::v1::tables::{Refusal, RefusalEffect, Reason, refusal::{InvalidPredicateDetail}};
    use prost::Message;
    let detail = "Membership intervals must be nonempty, ordered and disjoint";
    let cause = InvalidPredicateDetail { code: rtdb_schema::errors::INVALID_PREDICATE.name.into(), detail: detail.into() };
    let refusal = Refusal::new(Reason::InvalidPredicate(cause), RefusalEffect::NotApplied);
    Status::with_details(rtdb_wire::status::Code::InvalidArgument, detail, refusal.encode_to_vec().into())
}

fn membership_registry(set: &proto::filter::IndexScan) -> Result<MembershipRegistry, Status> {
    if set.project.is_empty() {
        return Err(invalid("missing membership member column"));
    }
    if set.valid.as_ref().is_some_and(|valid| valid.select.is_none()) {
        return Err(invalid("missing membership valid-time selection"));
    }
    Ok(MembershipRegistry {
        table: table(set.table.as_ref())?,
        index: set.index.clone(),
        partition_key: set.partition_key.to_vec(),
        valid: set.valid.as_ref().map(|valid| valid_select(Some(valid))).transpose()?,
        member_column: set.project.clone(),
    })
}

fn valid_select(select: Option<&proto::ValidSelect>) -> Result<ValidSelect, Status> {
    use proto::valid_select::Select;
    Ok(match select.and_then(|select| select.select.as_ref()) {
        None | Some(Select::All(_)) => ValidSelect::All,
        Some(Select::AtMicros(at)) => ValidSelect::At(*at),
        Some(Select::PresentMicros(at)) => ValidSelect::Present(*at),
        Some(Select::Overlaps(range)) => {
            let from = present("valid.overlaps.from_micros", range.from_micros).map_err(field_refused)?;
            ValidSelect::Overlaps(ValidTime::new(from, range.to_micros).ok_or_else(|| invalid("an empty valid-time range"))?)
        }
    })
}

pub fn predicate(predicate: Option<&proto::Predicate>) -> Result<Predicate, Status> {
    let predicate = predicate.ok_or_else(|| invalid("missing typed predicate"))?;
    let rows = carried::guarded(predicate);
    let places: BTreeSet<Vec<u8>> = rows.partition_in.iter().map(|place| place.to_vec()).collect();
    let families: BTreeSet<Vec<u8>> = rows.partition_prefixes.iter().map(|family| family.to_vec()).collect();
    Ok(Predicate {
        table: table(predicate.table.as_ref())?,
        partition_in: places,
        partition_prefixes: families,
        valid: valid_select(predicate.valid.as_ref())?,
        filter: predicate.filter.as_ref().map(filter).transpose()?,
    })
}

fn projection(projection: Option<&proto::Projection>) -> Projection {
    use proto::projection::Projection as Wire;
    match projection.and_then(|projection| projection.projection.as_ref()) {
        Some(Wire::Columns(columns)) => Projection::Columns(columns.names.iter().cloned().collect()),
        Some(Wire::Expiry(_)) => Projection::Expiry,
        Some(Wire::All(_)) | None => Projection::All,
    }
}

fn query_staged_parts(query: &proto::Query) -> Vec<&proto::query::Staged> {
    let mut parts = Vec::new();
    if let Some(s) = &query.staged { parts.push(s); }
    match &query.shape {
        Some(proto::query::Shape::Fuse(fuse)) => parts.extend(fuse.components.iter().filter_map(|c| c.staged.as_ref())),
        Some(proto::query::Shape::SpatialJoin(join)) => parts.extend(join.right.as_ref().and_then(|r| r.staged.as_ref())),
        Some(proto::query::Shape::NearestJoin(join)) => parts.extend(join.right.as_ref().and_then(|r| r.staged.as_ref())),
        _ => {}
    }
    parts
}

fn decoded_query_staged_edits(decoded: &DecodedQuery) -> usize {
    let extra: usize = match &decoded.query.shape {
        Shape::Fuse { components, .. } => components.iter().map(|c| c.staged.changes().count()).sum(),
        Shape::SpatialJoin { right, .. } | Shape::CorrelatedSpatialJoin { right, .. } | Shape::NearestJoin { right, .. } => right.staged.changes().count(),
        _ => 0,
    };
    decoded.query.staged.changes().count().saturating_add(extra)
}

pub fn queries(queries: &[proto::Query]) -> Result<Vec<DecodedQuery>, Status> {
    if !step::queries_within_limit(queries.len(), crate::MAX_QUERIES) {
        return Err(invalid("too many typed queries"));
    }
    let (legacy_edits, bytes) = queries.iter().flat_map(query_staged_parts).fold((0usize, 0usize), |(edits, bytes), staged| {
        (edits.saturating_add(staged.instant_series.len()).saturating_add(staged.additions.len()).saturating_add(staged.retractions.len()), bytes.saturating_add(staged.encoded_len()))
    });
    if !step::staged_budget_within_limits(legacy_edits, MAX_STAGED_EDITS, bytes, MAX_STAGED_BYTES) {
        return Err(invalid("staged overlays exceed the read's edit or byte limit"));
    }
    let decoded: Vec<DecodedQuery> = queries.iter().map(query).collect::<Result<_, _>>()?;
    let total_edits: usize = decoded.iter().map(decoded_query_staged_edits).sum();
    if !step::staged_budget_within_limits(total_edits, MAX_STAGED_EDITS, 0, MAX_STAGED_BYTES) {
        return Err(invalid("staged overlays exceed the read's edit or byte limit"));
    }
    Ok(decoded)
}

/// What the footprint of an answer offers for a guard.
#[derive(Clone, Copy, Debug)]
pub enum FootprintWitness<'a> {
    /// Nothing: the read asked for no witness.
    Unasked,
    /// The places it names, as a whole.
    PartitionWide,
    /// The sealed dependency.
    Derived(&'a [u8]),
}

impl<'a> FootprintWitness<'a> {
    pub fn sealed(token: Option<&'a [u8]>) -> Self {
        token.map_or(Self::PartitionWide, Self::Derived)
    }

    /// The part of a composed answer, which no token of the whole covers.
    pub fn of_component(self) -> Self {
        match self {
            Self::Unasked => Self::Unasked,
            Self::PartitionWide | Self::Derived(_) => Self::PartitionWide,
        }
    }
}

pub fn footprint_to_wire<D>(footprint: &ReadFootprint<D>, witness: FootprintWitness<'_>) -> proto::ReadFootprint {
    use proto::read_footprint::Dependency;
    let (dependency, witness) = match witness {
        FootprintWitness::Unasked => (Dependency::Unwitnessed(proto::Empty {}), None),
        FootprintWitness::PartitionWide => (Dependency::PartitionWide(proto::Empty {}), None),
        FootprintWitness::Derived(token) => (Dependency::Derived(Bytes::copy_from_slice(token)), Some(token)),
    };
    carried::footprint_message(table_to_wire(&footprint.table), FootprintRow {
        rows: SelectorRow { partition_in: encode::keys_to_wire(&footprint.partition_in), partition_prefixes: encode::keys_to_wire(&footprint.partition_prefixes) },
        statistics_limited: footprint.text_statistics_partition_limit,
        may_be_sampled: footprint.text_scores_may_be_sampled,
        count_digest: witness.and(footprint.count_contributor_digest).map(|digest| Bytes::copy_from_slice(&digest)),
        aggregate_digest: witness.and(footprint.aggregate_contributor_digest).map(|digest| Bytes::copy_from_slice(&digest)),
    }, dependency)
}

pub fn vector_served_to_wire(served: &VectorServed) -> proto::VectorServed {
    use proto::vector_served::Mode;
    let (mode, recall_target) = match served.mode {
        Nearness::Exact => (Mode::Exact, 1.0),
        Nearness::Approximate { recall } => (Mode::Approximate, recall.0),
    };
    use proto::vector_served::Route;
    use rtdb_read::{query::VectorRoute, read::ExactFallback};
    let route = match served.route {
        VectorRoute::Unknown => Route::Unknown,
        VectorRoute::Flat => Route::Flat,
        VectorRoute::Fallback(ExactFallback::ReaderScope) => Route::ReaderScope,
        VectorRoute::Fallback(ExactFallback::NoActiveRouter) => Route::NoActiveRouter,
        VectorRoute::Router => Route::Router,
    };
    proto::VectorServed {
        route: route as i32,
        mode: mode as i32, recall_target, exact: served.exact, bound: served.bound.0, examined: served.examined, beyond: served.beyond,
        after_approximate: Some(served.after_approximate),
    }
}

fn staged(staged: &proto::query::Staged) -> Result<Staged, Status> {
    let has_proto = !staged.additions.is_empty() || !staged.retractions.is_empty();
    match step::staged_overlay_kind(!staged.instant_series.is_empty(), !staged.arrow_ipc.is_empty(), has_proto) {
        step::StagedOverlayKind::ConflictSeries => Err(invalid("series edits cannot be mixed with row replacements")),
        step::StagedOverlayKind::ConflictArrow => Err(invalid("staged overlay cannot carry both protobuf rows and arrow_ipc")),
        step::StagedOverlayKind::InstantSeries => {
            let mut overlay = Staged::default();
            overlay.instant_series = staged.instant_series.iter().map(instant_edit).collect::<Result<_, _>>()?;
            Ok(overlay)
        }
        step::StagedOverlayKind::ArrowIpc => {
            let (decoded, edits) = wire_ipc::decode_staged(&staged.arrow_ipc)?;
            if !step::staged_budget_within_limits(edits, MAX_STAGED_EDITS, 0, MAX_STAGED_BYTES) {
                return Err(invalid("staged overlays exceed the read's edit or byte limit"));
            }
            Ok(decoded)
        }
        step::StagedOverlayKind::ProtoRows => {
            let additions = staged.additions.iter().map(typed_row).collect::<Result<Vec<_>, _>>()?;
            let retractions = staged.retractions.iter().map(|bytes| {
                let key = primary_key(bytes)?;
                Ok((key.prefix, key.suffix))
            }).collect::<Result<Vec<_>, Status>>()?;
            Staged::new(additions, retractions).map_err(invalid_request_status)
        }
    }
}

fn typed_row(row: &proto::query::staged::Row) -> Result<Row, Status> {
    let key = primary_key(&row.primary_key)?;
    let mut columns = BTreeMap::new();
    for field in &row.columns {
        if columns.insert(field.name.clone(), value(field.value.as_ref())?).is_some() {
            return Err(invalid("duplicate typed row column"));
        }
    }
    let valid = ValidTime::new(row.valid_from_micros.unwrap_or(i64::MIN), row.valid_to_micros)
        .ok_or_else(|| invalid("an empty typed valid-time range"))?;
    Ok(Row {
        key, units: row.units.iter().map(|unit| unit.to_vec()).collect(),
        valid, expires: row.expires_micros, columns,
    })
}

/// A public query and the continuation that its database must authenticate before executing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedQuery {
    pub query: Query,
    pub section_after: Option<SealedSectionCursor>,
}

fn decode_aggregate_measure(measure: &proto::Measure) -> Result<Measure, Status> {
    use proto::measure::Measure as WireMeasure;
    Ok(match measure.measure.as_ref().ok_or_else(|| invalid("missing measure"))? {
        WireMeasure::Count(_) => Measure::Count,
        WireMeasure::Sum(column) => Measure::Sum(column.clone()),
        WireMeasure::Min(column) => Measure::Min(column.clone()),
        WireMeasure::Max(column) => Measure::Max(column.clone()),
    })
}

fn decode_total_shape(total: &proto::query::Total) -> Result<Shape, Status> {
    Ok(Shape::Total {
        index: total.index.clone(),
        group: total.group.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
        frame: total.frame.as_ref().map(|frame| {
            let (time, moving_valid_time) = total_frame::read(frame.live_at_micros, frame.moving_valid_time).map_err(field_refused)?;
            Ok::<_, Status>(rtdb_index::total::TotalFrame { live_at: rtdb_value::timestamp::Timestamp(time), moving_valid_time })
        }).transpose()?,
    })
}

fn decode_fuse_rank(rank: Option<&proto::query::fuse::component::Rank>) -> Result<FuseRank, Status> {
    use proto::query::fuse::component::Rank;
    match rank.ok_or_else(|| invalid("missing fusion ranking"))? {
        Rank::Text(probe) if step::fuse_probe_shape_valid(probe.after.is_none(), probe.project.is_none(), probe.limit.into()) => {
            Ok(FuseRank::Text { index: probe.index.clone(), query: probe.query.clone() })
        }
        Rank::Vector(probe) if step::fuse_probe_shape_valid(probe.after.is_none(), probe.project.is_none(), probe.limit.into()) => {
            Ok(FuseRank::Vector {
                index: probe.index.clone(), vector: probe.vector.iter().copied().map(F32).collect(),
                near: nearness(probe.nearness.as_ref())?, within: probe.within.map(F64),
            })
        }
        Rank::Spatial(probe) if step::fuse_probe_shape_valid(probe.after.is_none(), probe.project.is_none(), probe.limit.into()) => {
            Ok(FuseRank::Spatial { index: probe.index.clone(), area: spatial_area(probe)? })
        }
        _ => Err(invalid("fusion probes leave projection, cut and depth unset")),
    }
}

fn decode_fuse_projection(project: Option<&proto::Projection>) -> Result<Projection, Status> {
    match project.and_then(|p| p.projection.as_ref()) {
        Some(proto::projection::Projection::All(_)) => Ok(Projection::All),
        Some(proto::projection::Projection::Columns(columns)) => {
            let fields: BTreeSet<_> = columns.names.iter().cloned().collect();
            if !step::decoded_entries_unique(fields.len(), columns.names.len()) {
                return Err(invalid("duplicate fusion projection column"));
            }
            Ok(Projection::Columns(fields))
        }
        _ => Err(invalid("each fusion component needs an explicit live projection")),
    }
}

fn decode_fuse_component(component: &proto::query::fuse::Component) -> Result<FuseComponent, Status> {
    let staged_val = match component.staged.as_ref().map(staged).transpose()? {
        Some(s) => s,
        None => Staged::default(),
    };
    Ok(FuseComponent {
        project: decode_fuse_projection(component.project.as_ref())?,
        predicate: Predicate {
            table: table(component.table.as_ref())?,
            partition_in: component.partition_in.iter().map(|place| place.to_vec()).collect(),
            partition_prefixes: component.partition_prefixes.iter().map(|family| family.to_vec()).collect(),
            valid: valid_select(component.valid.as_ref())?,
            filter: component.filter.as_ref().map(filter).transpose()?,
        },
        rank: decode_fuse_rank(component.rank.as_ref())?,
        weight: F64(present("fuse.weight", component.weight).map_err(field_refused)?),
        staged: staged_val,
    })
}

fn decode_fuse_shape(query: &proto::Query, fuse: &proto::query::Fuse) -> Result<Shape, Status> {
    if !step::fuse_query_shape_valid(query.predicate.is_some(), query.staged.is_some(), query.section_after.is_some(), fuse.components.len(), MAX_FUSE_COMPONENTS) {
        return Err(invalid("a fuse names 2 to 32 components, each with its own selection"));
    }
    let components = fuse.components.iter().map(decode_fuse_component).collect::<Result<Vec<_>, Status>>()?;
    Ok(Shape::Fuse { components, limit: fuse.limit, after: fuse.after.as_ref().map(ranked_cursor).transpose()? })
}

fn decode_spatial_join_area(area: Option<&proto::query::spatial_join::Area>) -> Result<SpatialArea, Status> {
    use proto::query::spatial_join::Area;
    match area.ok_or_else(|| invalid("missing spatial area"))? {
        Area::Within(area) => within(area),
        Area::CoveredByBox(area) => covered_by_box(area),
        Area::Near(area) => near(area),
        Area::NearGeometry(area) => near_geometry(area),
        Area::Intersects(area) => intersects(area),
        Area::Knn(area) => knn(area),
    }
}

fn decode_spatial_join_shape(join: &proto::query::SpatialJoin) -> Result<Shape, Status> {
    let right = join.right.as_ref().ok_or_else(|| invalid("a spatial join names its right side"))?;
    Ok(Shape::SpatialJoin {
        index: join.index.clone(), area: decode_spatial_join_area(join.area.as_ref())?,
        right: join_right(right)?, relation: spatial_relation(join.relation, join.distance_m)?,
        distance_m: join.distance_m.map(F64),
        project: projection(join.project.as_ref()), limit: join.limit,
        after: join.after.as_ref().map(join_cursor).transpose()?,
    })
}

// v1 has no Rows arm. Reserve a non-identifier in the left Text envelope only.
// Projection and limit keep their ordinary fields. The query carries the ordered
// list of OrderKeys, and the outer cursor alone may carry a position.
const JOIN_ROWS: &str = "\0rtdb.rows.v1";

// The v1 correlated envelope already carries a complete left page, a
// right selector and a join cursor. A reserved non-column prefix on origin
// selects a spatial relation, with pair limit in per and distance in radius_m.
const JOIN_REGION: &str = "\0rtdb.spatial.v1:";

fn decode_join_selection(join: &proto::query::NearestJoin) -> Result<Shape, Status> {
    use proto::query::nearest_join::Left;
    let left = match join.left.as_ref().ok_or_else(|| invalid("a correlated join names its left page"))? {
        Left::Text(text) if text.index == JOIN_ROWS => {
            if text.after.is_some() { return Err(invalid("a join row page carries no embedded cursor")); }
            Shape::Rows {
                project: projection(text.project.as_ref()), limit: text.limit, after: None,
                order: serde_json::from_str(&text.query).map_err(|_| invalid("invalid join row order"))?,
            }
        }
        Left::Text(text) => text_shape(text)?,
        Left::Vector(vector) => vector_shape(vector)?,
        Left::Spatial(spatial) => spatial_shape(spatial)?,
    };
    left.join_left_limit().map_err(Status::invalid_argument)?;
    Ok(left)
}

fn correlated_origin(tagged: &str) -> Result<(i32, &str), Status> {
    let malformed = || invalid("invalid correlated spatial origin");
    let (tag, origin) = tagged.split_once(':').ok_or_else(malformed)?;
    let code = tag.parse::<i32>().map_err(|_| malformed())?;
    if !step::spatial_origin(tag == code.to_string(), origin.len()) { return Err(malformed()); }
    Ok((code, origin))
}

fn decode_nearest_join_shape(join: &proto::query::NearestJoin) -> Result<Shape, Status> {
    let left = Box::new(decode_join_selection(join)?);
    let right = join_right(join.right.as_ref().ok_or_else(|| invalid("a correlated join names its right side"))?)?;
    let after = join.after.as_ref().map(join_cursor).transpose()?;
    if let Some(tagged) = join.origin.strip_prefix(JOIN_REGION) {
        let (code, origin) = correlated_origin(tagged)?;
        return Ok(Shape::CorrelatedSpatialJoin {
            left, origin: origin.into(), right, relation: spatial_relation(Some(code), join.radius_m)?,
            distance_m: join.radius_m.map(F64), limit: join.per, after,
        });
    }
    Ok(Shape::NearestJoin { left, origin: join.origin.clone(), right, radius_m: join.radius_m.map(F64), per: join.per, after })
}

fn decode_shape_scan_or_count(wire: &proto::query::Shape) -> Result<Shape, Status> {
    use proto::query::Shape as Wire;
    match wire {
        Wire::Rows(rows) => Ok(Shape::Rows { project: projection(rows.project.as_ref()), order: order(&rows.order)?, limit: rows.limit, after: rows.after.as_ref().map(keyset).transpose()? }),
        Wire::UnitRows(rows) => Ok(Shape::UnitRows { project: projection(rows.project.as_ref()), limit: rows.limit, after: rows.after.as_ref().map(keyset).transpose()? }),
        Wire::InstantSeries(rows) => Ok(Shape::InstantSeries {
            reduction: rows.reduction.as_ref().map(series::decode).transpose()?,
            direction: match rows.direction {
                1 => rtdb_read::query::SeriesDirection::Ascending,
                2 => rtdb_read::query::SeriesDirection::Descending,
                _ => return Err(invalid("a series read requires ascending or descending order")),
            },
            ids: rows.ids.iter().map(|id| id.to_vec()).collect(),
            prefix: rows.prefix.as_ref().map(|p| p.to_vec()),
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
        }),
        Wire::PrimaryRows(rows) => Ok(Shape::PrimaryRows { project: projection(rows.project.as_ref()), limit: rows.limit, after: rows.after.as_ref().map(keyset).transpose()?, include_system_from: rows.include_system_from }),
        _ => decode_shape_scan_count_tail(wire),
    }
}

fn decode_shape_scan_count_tail(wire: &proto::query::Shape) -> Result<Shape, Status> {
    use proto::query::Shape as Wire;
    match wire {
        Wire::StrictScan(scan) => decode_strict_scan_shape(scan),
        Wire::Count(_) => Ok(Shape::Count),
        Wire::CompleteCount(_) => Ok(Shape::CompleteCount),
        _ => Err(invalid("missing query shape")),
    }
}

fn decode_strict_scan_shape(scan: &proto::query::StrictScan) -> Result<Shape, Status> {
    let cells = scan.cells.as_ref().ok_or_else(|| invalid("a strict scan needs a cell window"))?;
    Ok(Shape::StrictScan {
        cells: rtdb_domain::cell::CellRange::new(present("strict_scan.cells.start", cells.start).map_err(field_refused)?, cells.end)
            .map_err(|_| invalid("a strict scan needs a nonempty cell window"))?,
        project: projection(scan.project.as_ref()), limit: scan.limit,
    })
}

fn decode_shape_meta_or_agg(wire: &proto::query::Shape) -> Result<Shape, Status> {
    use proto::query::Shape as Wire;
    Ok(match wire {
        Wire::CountContributors(r) => {
            let witness = r.witness.as_ref().ok_or_else(|| invalid("missing count witness"))?;
            Shape::CountContributors(rtdb_read::count_contributors::Request {
                witness: rtdb_read::query_witness::QueryWitness { sealed: witness.token.to_vec(), recipe: witness.recipe.to_vec() }, columns: r.columns.iter().cloned().collect(),
                after: r.after.as_ref().map(answer::contributor_position_from_wire).transpose()?,
            })
        }
        Wire::Aggregate(a) => Shape::Aggregate { group_by: a.group_by.clone(), measures: a.measures.iter().map(decode_aggregate_measure).collect::<Result<_, _>>()? },
        Wire::CompleteGroups(a) => Shape::CompleteGroups { group_by: a.group_by.clone(), measures: a.measures.iter().map(decode_aggregate_measure).collect::<Result<_, _>>()? },
        Wire::Total(total) => decode_total_shape(total)?,
        _ => return Err(invalid("missing query shape")),
    })
}

fn decode_ranked_or_join_shape(query: &proto::Query, wire: &proto::query::Shape) -> Result<Shape, Status> {
    use proto::query::Shape as Wire;
    match wire {
        Wire::Text(text) => text_shape(text),
        Wire::Vector(vector) => vector_shape(vector),
        Wire::Spatial(spatial) => spatial_shape(spatial),
        Wire::Fuse(fuse) => decode_fuse_shape(query, fuse),
        Wire::SpatialJoin(join) => decode_spatial_join_shape(join),
        Wire::NearestJoin(join) => decode_nearest_join_shape(join),
        _ => Err(invalid("Describe selects only a table")),
    }
}

fn decode_query_shape(query: &proto::Query, wire: &proto::query::Shape) -> Result<Shape, Status> {
    use proto::query::Shape as Wire;
    match wire {
        Wire::Rows(_) | Wire::UnitRows(_) | Wire::InstantSeries(_) | Wire::PrimaryRows(_)
        | Wire::StrictScan(_) | Wire::Count(_) | Wire::CompleteCount(_) => decode_shape_scan_or_count(wire),
        Wire::CountContributors(_)
        | Wire::Aggregate(_) | Wire::CompleteGroups(_) | Wire::Total(_) => decode_shape_meta_or_agg(wire),
        Wire::Sql(_) => Err(invalid("A statement must be the sole query")),
        other => decode_ranked_or_join_shape(query, other),
    }
}

fn finish_decoded_query(query: &proto::Query, shape: Shape) -> Result<DecodedQuery, Status> {
    let section_after = query.section_after.as_ref().map(SealedSectionCursor::from_wire).transpose()?;
    if !step::section_cursor_allowed(section_after.is_some(), supports_section_cursor(&shape)) {
        return Err(invalid("the section cursor must accompany a section-paged query"));
    }
    let representative = match &shape {
        Shape::Fuse { components, .. } => components.first().ok_or_else(|| invalid("a fuse names its components"))?.predicate.clone(),
        _ => predicate(query.predicate.as_ref())?,
    };
    let staged_val = match query.staged.as_ref().map(staged).transpose()? { Some(s) => s, None => Staged::default() };
    let decoded = Query { predicate: representative, shape, staged: staged_val, section_after: None };
    if matches!(decoded.shape, Shape::Fuse { .. }) { decoded.check_fuse().map_err(rtdb_wire::status::Status::invalid_argument)?; }
    Ok(DecodedQuery { query: decoded, section_after })
}

pub fn query(query: &proto::Query) -> Result<DecodedQuery, Status> {
    let wire = query.shape.as_ref().ok_or_else(|| invalid("missing query shape"))?;
    if let proto::query::Shape::Describe(describe) = wire {
        if !step::describe_query_shape_valid(query.predicate.is_some(), query.staged.is_some(), query.section_after.is_some()) {
            return Err(invalid("Describe selects only a table"));
        }
        return Ok(DecodedQuery { query: Read::Describe { table: table(describe.table.as_ref())? }.into(), section_after: None });
    }
    let shape = decode_query_shape(query, wire)?;
    finish_decoded_query(query, shape)
}

fn supports_section_cursor(shape: &Shape) -> bool {
    matches!(shape, Shape::Rows { .. } | Shape::StrictScan { .. } | Shape::Count | Shape::CountContributors(_) | Shape::Aggregate { .. })
}

/// The existing authenticated section cursor, carried unchanged between replies and requests.
#[derive(Clone, PartialEq, Eq)]
pub struct SealedSectionCursor {
    cut: Cut,
    time_micros: Option<i64>,
    token: Bytes,
}

/// Prints the cut and its time, and leaves the token out.
impl std::fmt::Debug for SealedSectionCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedSectionCursor")
            .field("cut", &self.cut)
            .field("time_micros", &self.time_micros)
            .finish_non_exhaustive()
    }
}

impl SealedSectionCursor {
    pub fn from_wire(cursor: &proto::SectionCursor) -> Result<Self, Status> {
        let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a section cursor must name its cut"))?;
        let cut = cut.told().map_err(|refused| invalid_request_status(format!("the cut of a section cursor: {refused}")))?;
        if cursor.token.is_empty() { return Err(invalid("a section cursor must carry an authenticated position")); }
        Ok(Self { cut: Cut::new(cut.database, cut.position), time_micros: cut.time_micros, token: cursor.token.clone() })
    }

    pub fn to_wire(&self) -> proto::SectionCursor {
        proto::SectionCursor {
            cut: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(&self.cut.database_id()),
                position: Some(self.cut.position()),
                time_micros: self.time_micros,
            }),
            token: self.token.clone(),
        }
    }

    pub fn cut(&self) -> Cut { self.cut }

    pub fn token(&self) -> &[u8] { &self.token }
}

fn nearness(near: Option<&proto::query::vector::Nearness>) -> Result<Option<Nearness>, Status> {
    use proto::query::vector::Nearness as Wire;
    Ok(match near {
        None => None,
        Some(Wire::Exact(_)) => Some(Nearness::Exact),
        Some(Wire::Recall(recall)) if *recall > 0.0 && *recall <= 1.0 => Some(Nearness::Approximate { recall: F64(*recall) }),
        Some(Wire::Recall(_)) => return Err(invalid("a vector recall target must lie in (0, 1]")),
    })
}

pub fn primary_key(bytes: &[u8]) -> Result<rtdb_schema::model::PrimaryKey, Status> {
    rtdb_schema::model::PrimaryKey::decode(bytes).ok_or_else(|| invalid("invalid primary key"))
}

pub fn ranked_cursor(cursor: &proto::RankedCursor) -> Result<RankedCursor, Status> {
    let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a ranked cursor must name its cut"))?;
    let cut = cut.told().map_err(|refused| invalid_request_status(format!("the cut of a ranked cursor: {refused}")))?;
    let (score, cell, ordinal, valid_from) = step::ranked_coordinates(
        cursor.score, cursor.cell, cursor.ordinal, cursor.valid_from_micros,
    ).ok_or_else(|| invalid("a ranked cursor must name each part of its position"))?;
    let key = primary_key(&cursor.primary_key)?;
    if !step::ranked_cursor_bounds_valid(score.is_finite(), score >= 0.0, key.suffix.len(), key.prefix.len(), MAX_KEY_BYTES) {
        return Err(invalid("a ranked cursor must name a finite score and primary key"));
    }
    Ok(RankedCursor {
        cut: Cut::new(cut.database, cut.position),
        generation: cursor.generation.as_ref().try_into().map_err(|_| invalid("a ranked cursor generation must hold 32 bytes"))?,
        ranking: cursor.ranking.as_ref().try_into().map_err(|_| invalid("a ranked cursor ranking must hold 32 bytes"))?,
        position: RankedPosition {
            table: cursor.table.as_ref().map(|name| table(Some(name))).transpose()?,
            score: F64(score),
            cell,
            key,
            version: rtdb_storage_encoding::coord::Version(cursor.version
                .ok_or_else(|| invalid("a ranked cursor must name its row version"))?),
            ordinal,
            valid_from,
        },
    })
}

fn text_shape(text: &proto::query::Text) -> Result<Shape, Status> {
    Ok(Shape::Text {
        index: text.index.clone(), query: text.query.clone(), project: projection(text.project.as_ref()), limit: text.limit,
        after: text.after.as_ref().map(ranked_cursor).transpose()?,
    })
}

fn vector_shape(vector: &proto::query::Vector) -> Result<Shape, Status> {
    Ok(Shape::Vector {
        index: vector.index.clone(),
        vector: vector.vector.iter().map(|item| F32(*item)).collect(),
        near: nearness(vector.nearness.as_ref())?,
        project: projection(vector.project.as_ref()),
        limit: vector.limit,
        after: vector.after.as_ref().map(ranked_cursor).transpose()?,
        within: vector.within.map(F64),
    })
}

fn spatial_area(spatial: &proto::query::Spatial) -> Result<SpatialArea, Status> {
    use proto::query::spatial::Area;
    match spatial.area.as_ref().ok_or_else(|| invalid("missing spatial area"))? {
        Area::Within(area) => within(area),
        Area::CoveredByBox(area) => covered_by_box(area),
        Area::Near(area) => near(area),
        Area::NearGeometry(area) => near_geometry(area),
        Area::Intersects(area) => intersects(area),
        Area::Knn(area) => knn(area),
    }
}

fn spatial_shape(spatial: &proto::query::Spatial) -> Result<Shape, Status> {
    Ok(Shape::Spatial {
        index: spatial.index.clone(),
        area: spatial_area(spatial)?,
        project: projection(spatial.project.as_ref()),
        limit: spatial.limit,
        after: spatial.after.as_ref().map(ranked_cursor).transpose()?,
    })
}

/// A coordinate or a radius of a query. Zero is a place on the earth, so one that was left out is refused.
fn said(field: &'static str, wire: Option<f64>) -> Result<F64, Status> {
    present(field, wire).map(F64).map_err(field_refused)
}

fn within(area: &proto::Within) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Within {
        west: said("within.west", area.west)?, south: said("within.south", area.south)?,
        east: said("within.east", area.east)?, north: said("within.north", area.north)?,
    })
}

fn covered_by_box(area: &proto::Within) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::CoveredByBox {
        west: said("covered_by_box.west", area.west)?, south: said("covered_by_box.south", area.south)?,
        east: said("covered_by_box.east", area.east)?, north: said("covered_by_box.north", area.north)?,
    })
}

fn near(area: &proto::Near) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Near {
        lon: said("near.lon", area.lon)?, lat: said("near.lat", area.lat)?, radius_m: said("near.radius_m", area.radius_m)?,
    })
}

fn near_geometry(area: &proto::NearGeometry) -> Result<SpatialArea, Status> {
    if !step::wkb_within_limit(area.wkb.len(), MAX_WKB_BYTES) { return Err(invalid("spatial WKB exceeds 1 MiB")); }
    Ok(SpatialArea::NearGeometry { wkb: area.wkb.to_vec(), radius_m: area.radius_m.map(F64) })
}

const _: () = {
    use proto::SpatialRelation as Wire;
    assert!(Wire::Intersects as i32 == 0);
    assert!(Wire::Within as i32 == 1);
    assert!(Wire::CoveredBy as i32 == 2);
    assert!(Wire::Contains as i32 == 3);
    assert!(Wire::Covers as i32 == 4);
    assert!(Wire::Touches as i32 == 5);
    assert!(Wire::Crosses as i32 == 6);
    assert!(Wire::Overlaps as i32 == 7);
    assert!(Wire::Equals as i32 == 8);
};

fn spatial_relation(raw: Option<i32>, distance_m: Option<f64>) -> Result<SpatialRelation, Status> {
    let relation = spatial_step::relation_step(raw).ok_or_else(|| invalid("unknown spatial relation"))?;
    relation.check_distance(distance_m.map(F64)).map_err(invalid)?;
    Ok(relation)
}

fn intersects(area: &proto::Intersects) -> Result<SpatialArea, Status> {
    if !step::wkb_within_limit(area.wkb.len(), MAX_WKB_BYTES) { return Err(invalid("spatial WKB exceeds 1 MiB")); }
    Ok(SpatialArea::Intersects {
        relation: spatial_relation(area.relation, area.distance_m)?,
        wkb: area.wkb.to_vec(), distance_m: area.distance_m.map(F64),
    })
}

fn knn(area: &proto::Knn) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Knn { lon: said("knn.lon", area.lon)?, lat: said("knn.lat", area.lat)? })
}

fn join_right(right: &proto::query::spatial_join::Right) -> Result<JoinRight, Status> {
    Ok(JoinRight {
        predicate: Predicate {
            table: table(right.table.as_ref())?,
            partition_in: right.partition_in.iter().map(|place| place.to_vec()).collect(),
            partition_prefixes: right.partition_prefixes.iter().map(|family| family.to_vec()).collect(),
            valid: valid_select(right.valid.as_ref())?,
            filter: right.filter.as_ref().map(filter).transpose()?,
        },
        index: right.index.clone(),
        project: projection(right.project.as_ref()),
        staged: right.staged.as_ref().map(staged).transpose()?.unwrap_or_default(),
    })
}

/// The non-digest tag distinguishes a keyset from a ranked position.
/// A keyset has no independent cut, generation, score or rank coordinates.
fn join_left_cursor(cursor: &proto::RankedCursor) -> Result<JoinLeft, Status> {
    if cursor.ranking.as_ref() != JOIN_ROWS.as_bytes() { return ranked_cursor(cursor).map(JoinLeft::Ranked); }
    let wire = proto::Keyset::decode(cursor.primary_key.clone()).map_err(|_| invalid("invalid join row keyset"))?;
    let left = JoinLeft::Rows(keyset(&wire)?);
    if cursor != &encode::join_left_to_wire(&left) { return Err(invalid("noncanonical join row cursor")); }
    Ok(left)
}

pub fn join_cursor(cursor: &proto::query::JoinCursor) -> Result<rtdb_read::query::JoinCursor, Status> {
    let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a join cursor must name its cut"))?;
    let cut = cut.told().map_err(|refused| invalid_request_status(format!("the cut of a join cursor: {refused}")))?;
    Ok(rtdb_read::query::JoinCursor {
        cut: Cut::new(cut.database, cut.position),
        generation: cursor.generation.as_ref().try_into().map_err(|_| invalid("a join cursor generation must hold 32 bytes"))?,
        left: cursor.left.as_ref().map(join_left_cursor).transpose()?,
        skip: cursor.skip.ok_or_else(|| invalid("a join cursor must say how many partners it passed"))?,
        right: cursor.right.as_ref().map(ranked_cursor).transpose()?,
    })
}

pub fn ranked_cursor_to_wire(cursor: &RankedCursor) -> proto::RankedCursor {
    proto::RankedCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&cursor.cut.database_id()),
            position: Some(cursor.cut.position()),
            time_micros: None,
        }),
        generation: Bytes::copy_from_slice(&cursor.generation),
        ranking: Bytes::copy_from_slice(&cursor.ranking),
        table: cursor.position.table.as_ref().map(table_to_wire),
        score: Some(cursor.position.score.0),
        cell: Some(cursor.position.cell),
        primary_key: cursor.position.key.encoded().into(),
        version: Some(cursor.position.version.0),
        ordinal: Some(cursor.position.ordinal),
        valid_from_micros: Some(cursor.position.valid_from),
    }
}

/// Resolves continuations before routing so the catalog and a replica both serve the same exact cut.
#[cfg(test)]
pub fn pin_typed_read(request: &mut crate::v1::QueryRequest) -> Result<(), Status> {
    if let Some(cut) = typed_read_cursor_cut(request)? {
        request.selector = ReadAt::Exact(cut.position()).to_wire();
        request.identity = Some(crate::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(&cut.database_id())));
    }
    Ok(())
}

fn ranked_after(shape: Option<&proto::query::Shape>) -> Option<&proto::RankedCursor> {
    use proto::query::Shape;
    match shape {
        Some(Shape::Text(text)) => text.after.as_ref(),
        Some(Shape::Vector(vector)) => vector.after.as_ref(),
        Some(Shape::Spatial(spatial)) => spatial.after.as_ref(),
        Some(Shape::Fuse(fuse)) => fuse.after.as_ref(),
        _ => None,
    }
}

fn joined_after(shape: Option<&proto::query::Shape>) -> Option<&proto::query::JoinCursor> {
    use proto::query::Shape;
    match shape {
        Some(Shape::SpatialJoin(join)) => join.after.as_ref(),
        Some(Shape::NearestJoin(join)) => join.after.as_ref(),
        _ => None,
    }
}

fn query_cursor(query: &proto::Query) -> step::CursorSource<&proto::RankedCursor, &proto::query::JoinCursor, &proto::SectionCursor> {
    use proto::query::Shape;
    let shape = query.shape.as_ref();
    let paged = matches!(shape, Some(Shape::Rows(_) | Shape::StrictScan(_) | Shape::Count(_) | Shape::CountContributors(_) | Shape::Aggregate(_)));
    step::cursor_source(ranked_after(shape), joined_after(shape), query.section_after.as_ref(), paged)
}

/// Even a malformed continuation is an attempt to resume a page.
pub fn continues(queries: &[proto::Query]) -> bool {
    queries.iter().any(|q| !matches!(query_cursor(q), step::CursorSource::Start))
}

const CUT_AGREEMENT: &str = "a cursor must agree with the exact cut of the read";

/// Resolves the exact cut named by the continuations without changing the encoded request.
pub fn typed_read_cursor_cut(request: &crate::v1::QueryRequest) -> Result<Option<Cut>, Status> {
    use step::CursorSource;
    let at = ReadAt::from_wire(request.selector.as_ref())?;
    let mut cuts = CursorCuts::default();
    for query in &request.queries {
        let intent = match query_cursor(query) {
            CursorSource::Ranked(after) => CursorCut::Ranked(ranked_cursor(after)?.cut),
            CursorSource::Joined(after) => CursorCut::Ranked(join_cursor(after)?.cut),
            CursorSource::Section(after) => CursorCut::Section(SealedSectionCursor::from_wire(after)?.cut()),
            CursorSource::Start => continue,
            CursorSource::Invalid => return Err(invalid("the section cursor must accompany a section-paged query")),
        };
        cuts.include(intent, request.named_database()).map_err(|_| invalid(CUT_AGREEMENT))?;
    }
    check_cursor_cut_selector(at, &cuts)
}

fn check_cursor_cut_selector(at: ReadAt, cuts: &CursorCuts) -> Result<Option<Cut>, Status> {
    let Some(common) = cuts.common() else { return Ok(None); };
    match at {
        ReadAt::Head => Ok(Some(common)),
        ReadAt::Exact(position) => {
            cuts.require_exact(Version(position)).map_err(|error| {
                if error.is(&Kind::Conflict(ConflictKind::RankedContinuationStale)) {
                    rtdb_wire::status::anomaly(error)
                } else {
                    invalid(CUT_AGREEMENT)
                }
            })?;
            Ok(Some(common))
        }
        ReadAt::AtLeast(_) | ReadAt::Speculative => return Err(invalid(CUT_AGREEMENT)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request of a few hundred bytes whose overlay states a body of 64 TiB is refused. It must not make room for it: a
    /// failed allocation ends the process, and with it every other client's work.
    #[test]
    fn an_overlay_that_states_more_than_it_holds_is_refused() {
        let overlay = Staged::new(Vec::new(), vec![(b"place".to_vec(), b"id".to_vec())]).unwrap();
        let honest = wire_ipc::encode_staged(&overlay).unwrap();
        let wire = |arrow_ipc: Vec<u8>| proto::query::Staged { arrow_ipc: arrow_ipc.into(), ..Default::default() };
        assert!(staged(&wire(honest.to_vec())).is_ok());

        // The schema's message, then the prefix of the batch's message.
        let schema = u32::from_le_bytes(honest[4..8].try_into().unwrap()) as usize;
        let batch = 8 + schema + 8;
        let message = rtdb_arrow_ipc::root_as_message(&honest[batch..]).unwrap();
        let slot = usize::from(message.table().vtable().get(rtdb_arrow_ipc::Message::VT_BODYLENGTH));
        let at = batch + message.table().loc() + slot;
        assert!(slot != 0 && honest[at..at + 8] == message.bodyLength().to_le_bytes());
        for stated in [1i64 << 46, i64::MAX, -1] {
            let mut bytes = honest.to_vec();
            bytes[at..at + 8].copy_from_slice(&stated.to_le_bytes());
            let refused = staged(&wire(bytes)).unwrap_err();
            assert_eq!(refused.code(), rtdb_wire::status::Code::InvalidArgument, "{stated}");
        }
    }

    /// Each of these holds an honest number of bytes and asks for far more memory: zeros that were packed, columns that share
    /// one buffer, and a list with a bit for each value.
    #[test]
    fn an_overlay_that_grows_when_it_is_read_is_refused() {
        use arrow_array::{ArrayRef, BinaryArray, BooleanArray, ListArray, RecordBatch, StringArray};
        use rtdb_arrow_ipc::{CompressionType, MetadataVersion, writer::{IpcWriteOptions, StreamWriter}};
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_schema::model::{ID, UNITS};
        use std::sync::Arc;

        let batch = |more: Vec<(Field, ArrayRef)>| {
            let units: ArrayRef = Arc::new(ListArray::new(
                Arc::new(Field::new("item", DataType::Binary, false)), arrow_buffer::OffsetBuffer::from_lengths([0]),
                Arc::new(BinaryArray::from(Vec::<&[u8]>::new())), None,
            ));
            let own = [
                (Field::new(ID, DataType::Binary, false), Arc::new(BinaryArray::from(vec![b"place\0\x01id".as_slice()])) as ArrayRef),
                (Field::new("_retract", DataType::Boolean, false), Arc::new(BooleanArray::from(vec![false])) as ArrayRef),
                (Field::new(UNITS, units.data_type().clone(), false), units),
            ];
            let (fields, columns): (Vec<_>, Vec<_>) = own.into_iter().chain(more).unzip();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
        };
        let read = |batch: &RecordBatch, compression| {
            let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap().try_with_compression(compression).unwrap();
            let mut writer = StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).unwrap();
            writer.write(batch).unwrap();
            staged(&proto::query::Staged { arrow_ipc: writer.into_inner().unwrap().into(), ..Default::default() })
        };
        let text = |length| (Field::new("t", DataType::Utf8, true), Arc::new(StringArray::from(vec!["0".repeat(length)])) as ArrayRef);
        let flags = |count| {
            let item = Arc::new(Field::new("item", DataType::Boolean, true));
            let list = ListArray::new(Arc::clone(&item), arrow_buffer::OffsetBuffer::from_lengths([count]), Arc::new(BooleanArray::from(vec![true; count])), None);
            (Field::new("flags", DataType::List(item), true), Arc::new(list) as ArrayRef)
        };
        assert!(read(&batch(vec![text(9), flags(9)]), None).is_ok());
        assert!(read(&batch(vec![text(1 << 16)]), Some(CompressionType::ZSTD)).err().unwrap().message().contains("Compressed"));
        let limit = "staged overlays exceed the read's edit or byte limit";
        assert!(read(&batch(vec![flags(4 << 20)]), None).err().unwrap().message().contains(limit));
        assert!(read(&batch(vec![text(2 << 20)]), None).err().unwrap().message().contains(limit));
    }

    #[test]
    fn comparison_tags_round_trip_including_zero_and_strict_bounds() {
        use proto::CompareOp as Wire;
        for (op, wire) in [
            (Compare::Eq, Wire::Eq), (Compare::Ne, Wire::Ne),
            (Compare::Lt, Wire::Lt), (Compare::Le, Wire::Le),
            (Compare::Gt, Wire::Gt), (Compare::Ge, Wire::Ge),
        ] {
            let comparison = Filter::Compare { column: Column::Id, op, value: Value::Int64(7) };
            let encoded = filter_to_wire(&comparison);
            assert!(matches!(&encoded.filter, Some(proto::filter::Filter::Compare(c)) if c.op == Some(wire as i32)));
            assert_eq!(filter(&encoded).unwrap(), comparison);
        }
        for tag in [i32::MIN, -1, 6, i32::MAX] {
            assert!(decode_compare_op(Some(tag)).is_err());
        }
    }

    #[test]
    fn a_filter_with_an_unknown_operator_or_side_is_refused() {
        use proto::filter::Filter as Wire;
        let column = Some(proto::Column { column: Some(proto::column::Column::Field("n".into())) });
        let compare = |op| proto::Filter { filter: Some(Wire::Compare(proto::filter::Compare {
            column: column.clone(), op, value: Some(value_to_wire(&Value::Int64(7))),
        })) };
        let keyset = |side| proto::Filter { filter: Some(Wire::Keyset(proto::filter::KeysetBound {
            order: Vec::new(), key: Some(proto::Keyset { values: vec![value_to_wire(&Value::Int64(7))] }), side,
        })) };
        let refused = |wire: &proto::Filter| filter(wire).unwrap_err().code() == rtdb_wire::status::Code::InvalidArgument;
        assert!(filter(&compare(Some(proto::CompareOp::Ge as i32))).is_ok());
        assert!(filter(&keyset(Some(proto::KeysetSide::Through as i32))).is_ok());
        assert!(refused(&compare(Some(6))));
        assert!(refused(&keyset(Some(2))));
        assert!(refused(&compare(None)));
        assert!(refused(&keyset(None)));
        let nested = proto::Filter { filter: Some(Wire::Not(Box::new(compare(Some(6))))) };
        assert!(refused(&nested), "a Not over an unknown operator selects no row");
    }

    /// A definition without columns that names no label column and places no row.
    fn bare(table: &TableName) -> proto::TableDef {
        proto::TableDef {
            table: Some(table_to_wire(table)), valid_mode: Some(proto::ValidMode::None as i32), expires: Some(false),
            visible_by: Some(proto::table_def::VisibleBy::NoneNamed(proto::Empty {})),
            primary_key: vec!["_id".into()], partition_by: None, ..Default::default()
        }
    }

    #[test]
    fn describe_round_trip_without_row_selection() {
        let table = TableName::new("app", "notes").unwrap();
        let def = definition(&bare(&table)).unwrap().def;
        let query = describe_to_wire(&table);
        let decoded = self::query(&query).unwrap();
        assert_eq!(decoded.query, Query::from(Read::Describe { table }));
        assert_eq!(query_to_wire(&decoded.query, None).unwrap(), query);
        let mut filtered = decoded.query;
        filtered.predicate.filter = Some(Filter::IsNull(Column::Id));
        assert_eq!(query_to_wire(&filtered, None).unwrap_err().message(), "Describe selects only a table");

        let code = || rtdb_index::errors::SECTION_MISSING.name.to_owned();
        for failure in [None, Some(StageFailure::Waits { code: code() }), Some(StageFailure::Final { code: code(), row: Iid([7; 16]) })] {
            let answer = Described {
                def: def.clone(), added: BTreeMap::from([("added".into(), 5)]),
                uncovered_fields: ["added".into()].into(),
                staged: vec![DescribedStage {
                    name: "by_added".into(), identity: [2; 32], definition_digest: [3; 32], declared_at_micros: 300,
                    coverage: SectionCoverage { held: 7, missing: 2, owners: 3 },
                    failure,
                }],
            };
            assert_eq!(described(&described_to_wire(&answer)).unwrap(), answer);
        }
    }

    #[test]
    fn a_public_definition_round_trips_its_partition_column() {
        let table = TableName::new("app", "placed").unwrap();
        let wire = proto::TableDef {
            partition_by: Some("_id".into()),
            ..bare(&table)
        };
        let DecodedDefinition { def, .. } = definition(&wire).unwrap();
        assert_eq!(def.partition_by, Some("_id".to_owned()));
        assert_eq!(definition_to_wire(&def, None), wire);
        assert_eq!(definition(&bare(&table)).unwrap().def.partition_by, None);
        assert!(definition(&proto::TableDef { partition_by: Some(String::new()), ..wire.clone() }).is_err());
        for (field, lost) in [
            ("definition.visible_by", proto::TableDef { visible_by: None, ..wire.clone() }),
            ("definition.valid_mode", proto::TableDef { valid_mode: None, ..wire.clone() }),
            ("definition.expires", proto::TableDef { expires: None, ..wire }),
        ] {
            assert_eq!(definition(&lost).unwrap_err().message(), format!("{field} is missing"));
        }
    }

    #[test]
    fn a_public_definition_round_trips_vector_router_and_spatial_filter_fields() {
        let table = TableName::new("app", "vectors").unwrap();
        let wire = proto::TableDef {
            table: Some(table_to_wire(&table)),
            columns: [("v", ColumnType::Vector { dims: 2 }), ("p", ColumnType::Point), ("region", ColumnType::Utf8)]
                .into_iter().map(|(name, ty)| proto::ColumnDef {
                name: name.into(), r#type: Some(column_type_to_wire(&ty)), nullable: Some(false),
                ..Default::default()
            }).collect(),
            indexes: vec![proto::IndexDef {
                name: "by_v".into(), kind: Some(proto::index_def::Kind::Vector("v".into())),
                vector_router: proto::VectorRouter::LearnedPerPartition as i32,
                vector_model: Some("embed/v2".into()), ..Default::default()
            }, proto::IndexDef {
                name: "by_p".into(), kind: Some(proto::index_def::Kind::Spatial("p".into())),
                spatial_filter_fields: vec!["region".into()], ..Default::default()
            }],
            ..bare(&table)
        };
        let DecodedDefinition { def, visibility, .. } = definition(&wire).unwrap();
        assert_eq!(visibility, None);
        assert!(matches!(&def.indexes[0].kind, IndexKind::Vector { model: Some(model), .. } if model == "embed/v2"));
        assert_eq!(def.indexes[1].fields().collect::<Vec<_>>(), ["p", "region"]);
        assert_eq!(definition_to_wire(&def, None), wire);
        for invalid_router in [proto::VectorRouter::Unspecified as i32, 99] {
            let mut invalid_wire = wire.clone();
            invalid_wire.indexes[0].vector_router = invalid_router;
            assert!(definition(&invalid_wire).is_err());
        }
        let mut invalid_wire = wire;
        invalid_wire.indexes[1].spatial_filter_fields.push("region".into());
        assert!(definition(&invalid_wire).is_err());
    }

    #[test]
    fn vector_read_preserves_an_omitted_nearness_and_explicit_exact_mode() {
        let table = TableName::new("app", "vectors").unwrap();
        let vector_query = |nearness| proto::Query {
            predicate: Some(proto::Predicate { table: Some(table_to_wire(&table)), ..Default::default() }),
            shape: Some(proto::query::Shape::Vector(proto::query::Vector {
                index: "by_v".into(), vector: vec![1.0, 0.0], nearness, ..Default::default()
            })),
            ..Default::default()
        };
        use proto::query::vector::Nearness as WireNearness;
        assert!(matches!(query(&vector_query(None)).unwrap().query.shape, Shape::Vector { near: None, .. }));
        assert!(matches!(
            query(&vector_query(Some(WireNearness::Exact(proto::Empty {})))).unwrap().query.shape,
            Shape::Vector { near: Some(Nearness::Exact), .. }
        ));
    }

    #[test]
    fn a_ranked_cursor_round_trips_and_selects_its_exact_read_cut() {
        let cursor = RankedCursor {
            cut: Cut::new([1; 16], 21),
            generation: [2; 32],
            ranking: [3; 32],
            position: RankedPosition {
                table: None,
                score: F64(0.75), cell: 5, key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() },
                version: rtdb_storage_encoding::coord::Version(20), ordinal: 7, valid_from: -10,
            },
        };
        let after = ranked_cursor_to_wire(&cursor);
        assert_eq!(ranked_cursor(&after).unwrap(), cursor);
        let zero = proto::RankedCursor {
            score: Some(-0.0), cell: Some(0), ordinal: Some(0), valid_from_micros: Some(0), version: Some(0),
            ..after.clone()
        };
        let position = ranked_cursor(&zero).unwrap().position;
        assert_eq!(position.score.0.to_bits(), (-0.0_f64).to_bits());
        assert_eq!((position.cell, position.ordinal, position.valid_from, position.version.0), (0, 0, 0, 0));
        for incomplete in [
            proto::RankedCursor { score: None, ..zero.clone() },
            proto::RankedCursor { cell: None, ..zero.clone() },
            proto::RankedCursor { ordinal: None, ..zero.clone() },
            proto::RankedCursor { valid_from_micros: None, ..zero.clone() },
            proto::RankedCursor { version: None, ..zero },
        ] {
            assert!(ranked_cursor(&incomplete).is_err());
        }
        use proto::query::{Fuse, Shape, Spatial, Text, Vector};
        for shape in [
            Shape::Text(Text { after: Some(after.clone()), ..Default::default() }),
            Shape::Vector(Vector { after: Some(after.clone()), ..Default::default() }),
            Shape::Spatial(Spatial { after: Some(after.clone()), ..Default::default() }),
            Shape::Fuse(Fuse { after: Some(after), ..Default::default() }),
        ] {
            let mut request = crate::v1::QueryRequest {
                queries: vec![proto::Query { shape: Some(shape), ..Default::default() }],
                ..Default::default()
            };
            pin_typed_read(&mut request).unwrap();
            assert_eq!(ReadAt::from_wire(request.selector.as_ref()).unwrap(), ReadAt::Exact(21));
            assert_eq!(request.named_database(), Some(&[1; 16][..]));
            request.selector = ReadAt::AtLeast(20).to_wire();
            assert!(pin_typed_read(&mut request).is_err());
            request.selector = ReadAt::Exact(22).to_wire();
            let stale = pin_typed_read(&mut request).unwrap_err();
            let error = rtdb_wire::status::decode_status_anomaly(&stale).unwrap();
            use rtdb_value::error::{ConflictKind, Kind, OutcomeEffect};
            assert_eq!(error.kind, Kind::Conflict(ConflictKind::RankedContinuationStale));
            assert_eq!(error.effect(), OutcomeEffect::NotApplied);
            request.identity = Some(crate::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(&[9; 16])));
            let invalid = pin_typed_read(&mut request).unwrap_err();
            assert_eq!(invalid.code(), rtdb_wire::status::Code::InvalidArgument);
            let refusal = proto::Refusal::decode(invalid.details()).unwrap();
            assert!(matches!(refusal.reason(), Some(proto::Reason::InvalidRequest(_))));
        }
    }

    #[test]
    fn conflicting_or_misplaced_cursors_are_resume_attempts_but_never_select_a_cut() {
        let mut request = crate::v1::QueryRequest { queries: vec![proto::Query::default()], ..Default::default() };
        assert!(!continues(&request.queries));
        assert_eq!(typed_read_cursor_cut(&request).unwrap(), None);
        request.queries[0].section_after = Some(proto::SectionCursor {
            cut: Some(proto::Cut { database_id: Bytes::from_static(&[2; 16]), position: Some(17), time_micros: None }),
            token: vec![1].into(),
        });
        assert!(continues(&request.queries));
        assert!(typed_read_cursor_cut(&request).is_err());
        request.queries[0].shape = Some(proto::query::Shape::Text(proto::query::Text {
            after: Some(proto::RankedCursor::default()), ..Default::default()
        }));
        assert!(matches!(query_cursor(&request.queries[0]), step::CursorSource::Invalid));
        assert!(continues(&request.queries));
        assert!(typed_read_cursor_cut(&request).is_err());
    }

    #[test]
    fn a_section_cursor_routes_to_its_database_and_exact_cut() {
        let mut request = crate::v1::QueryRequest {
            queries: vec![proto::Query {
                shape: Some(proto::query::Shape::Count(proto::Empty {})),
                section_after: Some(proto::SectionCursor {
                    cut: Some(proto::Cut { database_id: Bytes::from_static(&[2; 16]), position: Some(17), time_micros: None }),
                    token: vec![1].into(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        pin_typed_read(&mut request).unwrap();
        assert_eq!(ReadAt::from_wire(request.selector.as_ref()).unwrap(), ReadAt::Exact(17));
        assert_eq!(request.named_database(), Some(&[2; 16][..]));
        request.selector = ReadAt::Exact(18).to_wire();
        assert!(pin_typed_read(&mut request).is_err());
    }

    #[test]
    fn read_request_request_query_witnesses_defaults_false_and_round_trips_wire() {
        use prost::Message;

        let default_req = crate::v1::QueryRequest::default();
        assert!(!default_req.request_query_witnesses);

        let transactional_req = crate::v1::QueryRequest {
            database: "orders".into(),
            request_query_witnesses: true,
            ..Default::default()
        };
        let encoded = transactional_req.encode_to_vec();
        let decoded = crate::v1::QueryRequest::decode(encoded.as_slice()).unwrap();
        assert!(decoded.request_query_witnesses);
        assert_eq!(decoded.database, "orders");
    }
}

pub fn group_to_wire(group: &Group) -> proto::Group {
    proto::Group { key: group.key.iter().map(value_to_wire).collect(), measures: group.measures.iter().map(value_to_wire).collect() }
}

pub enum ChangeSelection {
    Rows(Selection),
    Indexed(rtdb_changes::interest::IndexedSelection),
}

/// Decode a selection for consumers that project literal row destinations.
pub fn selection(selection: &proto::Selection) -> Result<Selection, Status> {
    match change_selection(selection)? {
        ChangeSelection::Rows(selection) => Ok(selection),
        ChangeSelection::Indexed(_) => Err(invalid("an indexed IN requires a registry observation")),
    }
}

pub fn change_projection(selection: &proto::Selection) -> Result<ChangeProjection, Status> {
    let valid_cols = selection.columns.as_ref().is_some_and(|cols| {
        cols.names.is_sorted_by(|before, after| before < after)
            && cols.names.iter().all(|name| rtdb_schema::model::declared_column(name))
    });
    match step::change_projection_kind(selection.ids_only, selection.columns.is_some(), valid_cols) {
        step::ChangeProjectionKind::Full => Ok(ChangeProjection::Full),
        step::ChangeProjectionKind::Ids => Ok(ChangeProjection::Ids),
        step::ChangeProjectionKind::Columns => Ok(ChangeProjection::Columns(
            selection.columns.as_ref().map_or_else(BTreeSet::new, |c| c.names.iter().cloned().collect()),
        )),
        step::ChangeProjectionKind::Invalid => Err(invalid("invalid change projection")),
    }
}

pub fn change_selection(selection: &proto::Selection) -> Result<ChangeSelection, Status> {
    let keyable = |bytes: &[u8]| bytes.len() <= usize::from(u16::MAX);
    let rows = carried::selected(selection);
    if !rows.partition_in.iter().chain(rows.partition_prefixes).all(|bytes| keyable(bytes)) {
        return Err(invalid("a selected place or family is longer than any key holds"));
    }
    let selection = Selection {
        table: table(selection.table.as_ref())?,
        partition_in: rows.partition_in.iter().map(|place| place.to_vec()).collect(),
        partition_prefixes: rows.partition_prefixes.iter().map(|family| family.to_vec()).collect(),
        filter: selection.filter.as_ref().map(filter).transpose()?,
        projection: change_projection(selection)?,
    };
    if selection.filter.as_ref().is_some_and(Filter::contains_key_in) {
        if let Some(rows) = selection.literal_union() { return Ok(ChangeSelection::Rows(rows)); }
        return rtdb_changes::interest::IndexedSelection::new(selection).map(ChangeSelection::Indexed)
            .ok_or_else(|| invalid("a change interest names its indexed IN as the top-level filter"));
    }
    Ok(ChangeSelection::Rows(selection))
}

/// The rows a submit carries, by table, decoded without definitions: the judge checks each put against its table.
pub fn submit_rows(rows: &[proto::TableRows]) -> Result<BTreeMap<TableName, Vec<rows::SubmitRow>>, Status> {
    rows.iter().map(|rows| Ok((table(rows.table.as_ref())?, self::rows::decode_submit(&rows.arrow_ipc)?))).collect()
}

/// Zero-`BTreeMap` columnar decoding of submitted `TableRows` batches by table.
pub fn submit_rows_columnar(
    rows: &[proto::TableRows], memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<BTreeMap<TableName, rows::SubmitBatch>, append::AppendEnvelopeError> {
    rows.iter()
        .map(|rows| Ok((table(rows.table.as_ref())?, self::rows::decode_submit_columnar(&rows.arrow_ipc, memory)?)))
        .collect()
}

pub fn guard(wire: &proto::Guard) -> Result<rtdb_submit::submit::Guard, Status> {
    use proto::guard::Guard;
    match &wire.guard {
        Some(Guard::Unchanged(unchanged)) => Ok(rtdb_submit::submit::Guard::Unchanged {
            predicate: predicate(unchanged.predicate.as_ref())?,
            since: unchanged.since,
        }),
        Some(Guard::Absent(selection)) => Ok(rtdb_submit::submit::Guard::Absent { predicate: predicate(Some(selection))? }),
        Some(Guard::Witnessed(sealed)) => Ok(rtdb_submit::submit::Guard::Witnessed { sealed: sealed.to_vec() }),
        Some(Guard::Query(witness)) => Ok(rtdb_submit::submit::Guard::Query(rtdb_read::query_witness::QueryWitness {
            sealed: witness.token.to_vec(), recipe: witness.recipe.to_vec(),
        })),
        Some(Guard::Claim(_) | Guard::Version(_) | Guard::CountAtMost(_)) => Err(invalid("Unexpected statement guard")),
        None => Err(invalid("missing adapter guard")),
    }
}

#[cfg(test)]
mod round_trip;

mod submit_refusal;
pub use submit_refusal::{recorded_refusal_class, submit_cut_to_wire, submit_refusal_from_wire, submit_refusal_to_wire};

pub fn instant_edit(wire: &proto::InstantSeriesEdit) -> Result<rtdb_series::instant::Edit, Status> {
    use proto::instant_series_edit::Op as Wire;
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    let op = match wire.op.as_ref().ok_or_else(|| invalid("missing series operation"))? {
        Wire::Put(row) => {
            let units = row.units.iter().map(|unit| unit.to_vec()).collect::<std::collections::BTreeSet<_>>();
            if units.len() != row.units.len() { return Err(invalid("duplicate sample unit")); }
            Op::Put(Sample { at_micros: present("sample.at_micros", row.at_micros).map_err(field_refused)?, expires_micros: row.expires_micros,
                accepted_micros: row.accepted_micros, expires_after_micros: row.expires_after_micros, value: row.value.to_vec(), label: row.label.to_vec(), units })
        }
        Wire::PointMicros(t) => Op::Point(*t),
        Wire::Span(span) => {
            let SpanForm { from, to } = series_span(span);
            Op::Span {
                from: present("span.from_micros", from).map_err(field_refused)?,
                to: limit_of("span.end", to).map_err(field_refused)?,
            }
        }
    };
    let key = primary_key(&wire.primary_key)?;
    let edit = Edit {
        table: table(wire.table.as_ref())?, place: key.prefix, series_id: key.suffix, op,
        key_payload: wire.key_payload.to_vec(), label: wire.label.to_vec(),
    };
    if !edit.valid() { return Err(invalid("invalid instant series edit")); }
    Ok(edit)
}

pub fn instant_edit_to_wire(edit: &rtdb_series::instant::Edit) -> proto::InstantSeriesEdit {
    use proto::instant_series_edit::{Op as Wire, Sample};
    use rtdb_series::instant::Op;
    proto::InstantSeriesEdit {
        table: Some(table_to_wire(&edit.table)), primary_key: rtdb_storage_encoding::row_key::row_key(&edit.place, &edit.series_id).into(),
        key_payload: edit.key_payload.clone().into(), label: edit.label.clone().into(),
        op: Some(match &edit.op {
            Op::Put(row) => Wire::Put(Sample {
                at_micros: Some(row.at_micros), expires_micros: row.expires_micros,
                accepted_micros: row.accepted_micros, expires_after_micros: row.expires_after_micros, value: row.value.clone().into(), label: row.label.clone().into(),
                units: row.units.iter().cloned().map(Into::into).collect(),
            }),
            Op::Point(t) => Wire::PointMicros(*t),
            Op::Span { from, to } => Wire::Span(span_message(*from, *to)),
        }),
    }
}
