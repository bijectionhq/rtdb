//! The shared codec between `rtdb.data.v1` and the portable typed data plane.

use rtdb_typed::interest::{ChangeProjection, Selection};
use rtdb_typed::filter::{IndexedMembership, MembershipInterval, MembershipIntervalSet, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion};
use rtdb_index::projection::RouterScheme;
use rtdb_index::total::Overflow;
use rtdb_index::lifecycle::{SectionCoverage, StageLease};
use rtdb_typed::read::{CursorCut, CursorCuts, Described, DescribedStage, Read, StageFailure};
use rtdb_typed::submit::Mutation;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use prost::Message;
use rtdb_typed::{filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, F32, F64, FieldType, IndexDef, IndexKind, MAX_KEY_BYTES, MAX_QUERIES, PlaceBy, Row, TableDef, TableName, ValidTime, Value}, query::{Group, MAX_STAGED_BYTES, MAX_STAGED_EDITS, MAX_WKB_BYTES, Measure, Nearness, Projection, Query, RankedCursor, RankedPosition, ReadFootprint, Shape, SpatialArea, Staged, FuseComponent, FuseRank, JoinRight, MAX_FUSE_COMPONENTS, VectorServed}};
use rtdb_value::{coord::{Cut, Version}, error::{ConflictKind, Kind}, id::Iid, labels::Visibility};
use tonic::Status;

use crate::{
    carried::{self, series_span, span_message, FootprintRow, SelectorRow, SpanForm, TotalForm}, data::v1 as proto, status::{field_refused, invalid_request_status},
    told::{field::present, reach::limit_of},
};

pub mod append;
pub mod epochs;
pub mod owner_counter;
pub mod planning;
pub mod rows;
pub mod changes;
pub mod duty;
pub mod fences;
pub mod outcome;
pub mod purge;
pub mod work;
mod retention;
mod answer;
mod encode;
mod submit;
mod reply_bytes;
mod wire_ipc;
pub use answer::{DecodedAnswer, answer, answer_to_wire, columnar_answer_to_wire, sealed_answer_to_wire};
pub use encode::{filter_to_wire, guard_to_wire, predicate_to_wire, query_to_wire, selection_to_wire};
pub use submit::{expect_global_from_wire, global_key, global_ref_from_wire, global_ref_to_wire, reaction_from_wire, retry_key_from_wire, retry_key_to_wire, dedicated_turn_to_wire, submit_to_wire};
pub use retention::{FeedPinAccount, FeedPinSettlement, FeedPinTerms, feed_pin_account, feed_pin_terms, pin_register_accounts};
pub use rtdb_value::coord::SpeculativeGeneration;

/// The cut selected by a typed Data Read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadAt {
    Head,
    Exact(u64),
    AtLeast(u64),
    Speculative,
}

impl ReadAt {
    pub fn from_wire(at: Option<&proto::read_request::Selector>) -> Self {
        use proto::read_request::Selector;
        match at {
            None => Self::Head,
            Some(Selector::At(position)) => Self::Exact(*position),
            Some(Selector::MinCut(position)) => Self::AtLeast(*position),
            Some(Selector::Speculative(_)) => Self::Speculative,
        }
    }

    pub fn to_wire(self) -> Option<proto::read_request::Selector> {
        use proto::read_request::Selector;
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
    TableName::new(&table.schema, &table.name).ok_or_else(|| invalid("a typed table is app.<name> or sys.<name>"))
}

pub fn table_to_wire(table: &TableName) -> proto::Table {
    proto::Table { schema: table.schema.clone(), name: table.name.clone() }
}

pub fn prepare_index(wire: &proto::PrepareIndex) -> Result<Mutation, Status> {
    let DecodedDefinition { def, visibility, uncovered_fields } = definition(wire.def.as_ref().ok_or_else(|| invalid("missing stage definition"))?)?;
    if visibility.is_some() || !uncovered_fields.is_empty() {
        return Err(invalid("a stage projects its named table with its existing visibility and coverage"));
    }
    if wire.owner.len() > StageLease::MAX_OWNER_BYTES {
        return Err(invalid("a stage owner holds at most 64 bytes"));
    }
    let expires_at_micros = wire.expires_at_micros.ok_or_else(|| invalid("missing stage lease expiry"))?;
    Ok(Mutation::PrepareIndex {
        def, lease: StageLease { owner: wire.owner.to_vec(), expires_at_micros },
    })
}

pub fn prepare_index_to_wire(def: &TableDef, lease: &StageLease) -> proto::Mutation {
    proto::Mutation {
        bound_debits: Vec::new(),
        op: Some(proto::mutation::Op::PrepareIndex(proto::PrepareIndex {
            def: Some(definition_to_wire(def, None)),
            owner: Bytes::copy_from_slice(&lease.owner),
            expires_at_micros: Some(lease.expires_at_micros),
        })),
    }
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

pub fn described(wire: &proto::Described) -> Result<Described, Status> {
    let DecodedDefinition { def, uncovered_fields, .. } = definition(wire.def.as_ref().ok_or_else(|| invalid("missing described definition"))?)?;
    let staged = wire.staged.iter().map(|stage| {
        let identity = stage.identity.as_ref().try_into().map_err(|_| invalid("a staged index identity must hold 32 bytes"))?;
        if stage.owner.len() > StageLease::MAX_OWNER_BYTES {
            return Err(invalid("a stage owner holds at most 64 bytes"));
        }
        let coverage = coverage(stage.coverage.as_ref().ok_or_else(|| invalid("missing stage coverage"))?)?;
        let failure = match (stage.stall_code.clone(), stage.stall_row.as_deref()) {
            (None, None) => None,
            (Some(code), None) => Some(StageFailure::Waits { code }),
            (Some(code), Some(row)) => Some(StageFailure::Final {
                code, row: row.try_into().map(Iid).map_err(|_| invalid("a failed stage's row must hold 16 bytes"))?,
            }),
            (None, Some(_)) => return Err(invalid("a failed stage names a row without a code")),
        };
        Ok(DescribedStage {
            name: stage.name.clone(), identity, owner: stage.owner.to_vec(), expires_at_micros: stage.expires_at_micros,
            coverage, failure,
        })
    }).collect::<Result<_, Status>>()?;
    Ok(Described { def, uncovered_fields, added: wire.added.iter().map(|(name, position)| (name.clone(), *position)).collect(), staged })
}

pub fn described_to_wire(answer: &Described) -> proto::Described {
    proto::Described {
        def: Some(definition_with_coverage_to_wire(&answer.def, None, &answer.uncovered_fields)),
        added: answer.added.iter().map(|(name, position)| (name.clone(), *position)).collect(),
        staged: answer.staged.iter().map(described_stage_to_wire).collect(),
    }
}

pub fn described_stage_to_wire(stage: &DescribedStage) -> proto::described::PreparedIndex {
    proto::described::PreparedIndex {
        name: stage.name.clone(),
        identity: Bytes::copy_from_slice(&stage.identity),
        owner: Bytes::copy_from_slice(&stage.owner),
        expires_at_micros: stage.expires_at_micros,
        coverage: Some(coverage_to_wire(stage.coverage)),
        stall_code: stage.failure.as_ref().map(|failure| failure.code().to_owned()),
        stall_row: match &stage.failure {
            Some(StageFailure::Final { row, .. }) => Some(Bytes::copy_from_slice(&row.0)),
            Some(StageFailure::Waits { .. }) | None => None,
        },
    }
}

pub fn value(wire: Option<&proto::TypedValue>) -> Result<Value, Status> {
    use proto::typed_value::Value as Wire;
    Ok(match wire.and_then(|value| value.value.as_ref()).ok_or_else(|| invalid("missing typed value"))? {
        Wire::Null(_) => Value::Null,
        Wire::Bool(value) => Value::Bool(*value),
        Wire::Int64(value) => Value::Int64(*value),
        Wire::Float64(value) => Value::Float64(F64(*value)),
        Wire::Decimal(decimal) => {
            let unscaled = i128::from_be_bytes(decimal.unscaled.as_ref().try_into().map_err(|_| invalid("a decimal coefficient must hold 16 bytes"))?);
            let scale = present("decimal.scale", decimal.scale).map_err(field_refused)?;
            Value::decimal(unscaled, scale).ok_or_else(|| invalid("a decimal coefficient or scale exceeds Decimal128 precision"))?
        }
        Wire::Utf8(value) => Value::Utf8(value.clone()),
        Wire::Binary(value) => Value::Binary(value.to_vec()),
        Wire::TimestampMicros(value) => Value::Timestamp(*value),
        Wire::Id(value) => Value::Id(value.to_vec()),
        Wire::Vector(vector) => Value::Vector(vector.values.iter().map(|item| F32(*item)).collect()),
        Wire::Point(point) => match (point.lon, point.lat) {
            (Some(lon), Some(lat)) => Value::Point { lon: F64(lon), lat: F64(lat) },
            _ => return Err(invalid("a point must hold a longitude and a latitude")),
        },
        Wire::Geometry(wkb) => Value::Geometry(wkb.to_vec()),
        Wire::List(list) => Value::List(list.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?),
        Wire::Struct(wire) => {
            let fields: BTreeMap<_, _> =
                wire.fields.iter().map(|field| Ok((field.name.clone(), value(field.value.as_ref())?))).collect::<Result<_, Status>>()?;
            if fields.len() != wire.fields.len() { return Err(invalid("a struct value names a field twice")); }
            Value::Struct(fields)
        }
    })
}

pub fn bound_group_to_wire(group: &rtdb_typed::submit::BoundGroup) -> proto::BoundGroup {
    proto::BoundGroup {
        table: Some(table_to_wire(&group.table)),
        index: group.index.clone(),
        scope: group.scope.iter().map(value_to_wire).collect(),
    }
}

pub fn bound_group(wire: &proto::BoundGroup) -> Result<rtdb_typed::submit::BoundGroup, Status> {
    Ok(rtdb_typed::submit::BoundGroup {
        table: table(wire.table.as_ref())?,
        index: wire.index.clone(),
        scope: wire.scope.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
    })
}

pub fn value_to_wire(value: &Value) -> proto::TypedValue {
    use proto::typed_value::{self as wire, Value as Wire};
    let value = match value {
        Value::Null => Wire::Null(proto::Empty {}),
        Value::Bool(value) => Wire::Bool(*value),
        Value::Int64(value) => Wire::Int64(*value),
        Value::Float64(F64(value)) => Wire::Float64(*value),
        Value::Decimal { scale, unscaled } => Wire::Decimal(wire::Decimal {
            unscaled: Bytes::copy_from_slice(&unscaled.to_be_bytes()), scale: Some(u32::from(*scale)),
        }),
        Value::Utf8(value) => Wire::Utf8(value.clone()),
        Value::Binary(value) => Wire::Binary(Bytes::copy_from_slice(value)),
        Value::Timestamp(value) => Wire::TimestampMicros(*value),
        Value::Id(value) => Wire::Id(Bytes::copy_from_slice(value)),
        Value::Vector(vector) => Wire::Vector(wire::Vector { values: vector.iter().map(|F32(item)| *item).collect() }),
        Value::Point { lon: F64(lon), lat: F64(lat) } => Wire::Point(wire::Point { lon: Some(*lon), lat: Some(*lat) }),
        Value::Geometry(wkb) => Wire::Geometry(Bytes::copy_from_slice(wkb)),
        Value::List(values) => Wire::List(wire::Values { values: values.iter().map(value_to_wire).collect() }),
        Value::Struct(fields) => Wire::Struct(wire::Fields {
            fields: fields.iter().map(|(name, value)| wire::Field { name: name.clone(), value: Some(value_to_wire(value)) }).collect(),
        }),
    };
    proto::TypedValue { value: Some(value) }
}

pub fn column_type(ty: Option<&proto::ColumnType>) -> Result<ColumnType, Status> {
    use proto::column_type::Type;
    Ok(match ty.and_then(|ty| ty.r#type.as_ref()).ok_or_else(|| invalid("missing typed column type"))? {
        Type::Bool(_) => ColumnType::Bool,
        Type::Int64(_) => ColumnType::Int64,
        Type::Float64(_) => ColumnType::Float64,
        Type::Decimal(decimal) => ColumnType::decimal(decimal.precision, present("decimal.scale", decimal.scale).map_err(field_refused)?)
            .ok_or_else(|| invalid("a decimal column requires 1 to 38 digits and scale at most precision"))?,
        Type::Utf8(_) => ColumnType::Utf8,
        Type::Binary(_) => ColumnType::Binary,
        Type::Timestamp(_) => ColumnType::Timestamp,
        Type::Id(_) => ColumnType::Id,
        Type::Vector(vector) => ColumnType::Vector { dims: u16::try_from(vector.dims).map_err(|_| invalid("a vector is too wide"))? },
        Type::Point(_) => ColumnType::Point,
        Type::Geometry(_) => ColumnType::Geometry,
        Type::List(element) => ColumnType::List(Box::new(column_type(Some(element))?)),
        Type::Struct(fields) => ColumnType::Struct(fields.fields.iter().map(|field| Ok(FieldType {
            name: field.name.clone(),
            ty: column_type(field.r#type.as_ref())?,
            nullable: present("field.nullable", field.nullable).map_err(field_refused)?,
        })).collect::<Result<_, Status>>()?),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDefinition {
    pub def: TableDef,
    pub visibility: Option<Visibility>,
    pub uncovered_fields: std::collections::BTreeSet<String>,
}

pub fn definition(def: &proto::TableDef) -> Result<DecodedDefinition, Status> {
    use proto::{index_def::Kind, table_def::{Placement, VisibleBy}};
    let visibility = match present("definition.visible_by", def.visible_by.as_ref()).map_err(field_refused)? {
        VisibleBy::Visibility(vis) => Some(Visibility { column: vis.column.clone() }),
        VisibleBy::NoneNamed(_) => None,
    };
    let uncovered_fields: std::collections::BTreeSet<_> = def.uncovered_fields.iter().cloned().collect();
    if uncovered_fields.len() != def.uncovered_fields.len() { return Err(invalid("duplicate uncovered field")); }
    let def = TableDef {
        table: table(def.table.as_ref())?,
        columns: def.columns.iter().map(|column| {
            let ty = column_type(column.r#type.as_ref())?;
            let backfill = column.backfill.as_ref().map(|backfill| value(Some(backfill))).transpose()?
                .filter(|backfill| *backfill != Value::Null);
            if backfill.as_ref().is_some_and(|backfill| !ty.admits(backfill)) {
                return Err(invalid("a column backfill does not fit its column"));
            }
            let nullable = present("column.nullable", column.nullable).map_err(field_refused)?;
            Ok(ColumnDef { name: column.name.clone(), ty, nullable, backfill })
        }).collect::<Result<_, Status>>()?,
        indexes: def.indexes.iter().map(|index| {
            let kind = index.kind.as_ref().ok_or_else(|| invalid("missing typed index kind"))?;
            if !matches!(kind, Kind::Text(_)) && !index.text_filter_fields.is_empty() {
                return Err(invalid("text filter fields require a text index"));
            }
            if !matches!(kind, Kind::Vector(_)) && (!index.vector_filter_fields.is_empty()
                || index.vector_recall.is_some() || index.vector_model.is_some() || index.vector_router != 0)
            {
                return Err(invalid("vector options require a vector index"));
            }
            if !matches!(kind, Kind::Spatial(_)) && !index.spatial_partition_fields.is_empty() {
                return Err(invalid("spatial partition fields require a spatial index"));
            }
            let kind = match kind {
                Kind::Ordered(ordered) => IndexKind::Ordered { columns: ordered.columns.clone() },
                Kind::Total(total) => { let TotalForm { keeps_erased, overflow, on_expire, bound } = carried::total(total); IndexKind::Total {
                    group_by: total.group_by.clone(), sums: total.sums.clone(),
                    keeps_erased: present("total.keeps_erased", keeps_erased).map_err(field_refused)?,
                    bound: limit_of("total.limit", bound).map_err(field_refused)?.map(|bound| {
                        let max = present("total.bound.max", bound.max).map_err(field_refused)?;
                        let sum = present("total.bound.sum", bound.sum.clone()).map_err(field_refused)?;
                        Ok::<_, Status>(rtdb_typed::model::TotalBound::new(sum, max, bound.scope.clone()))
                    }).transpose()?,
                    on_expire: match proto::index_def::total::OnExpire::try_from(present("total.on_expire", on_expire).map_err(field_refused)?) {
                        Ok(proto::index_def::total::OnExpire::Drop) => rtdb_typed::model::OnExpire::Drop,
                        Ok(proto::index_def::total::OnExpire::Fold) => rtdb_typed::model::OnExpire::Fold,
                        Err(_) => return Err(invalid("a total requires a recognized expiry policy")),
                    },
                    overflow: match proto::Overflow::try_from(present("total.overflow", overflow).map_err(field_refused)?) {
                        Ok(proto::Overflow::Refuse) => Overflow::Refuse,
                        Ok(proto::Overflow::Clamp) => Overflow::Clamp,
                        Err(_) => return Err(invalid("a total requires a recognized overflow policy")),
                    },
                } }
                Kind::Text(column) => IndexKind::Text {
                    column: column.clone(),
                    analyzer: index.text_analyzer.clone().map(TryInto::try_into).transpose()
                        .map_err(|_: String| invalid("unknown typed text analyzer"))?.unwrap_or_default(),
                    filter_fields: index.text_filter_fields.clone(),
                },
                Kind::Vector(column) => IndexKind::Vector {
                    column: column.clone(), filter_fields: index.vector_filter_fields.clone(), recall: index.vector_recall.map(F64),
                    model: index.vector_model.clone(),
                    router: match proto::VectorRouter::try_from(index.vector_router) {
                        Ok(proto::VectorRouter::LearnedPerPlace) => RouterScheme::LearnedPerPlace,
                        _ => return Err(invalid("a vector index requires a recognized router scheme")),
                    },
                },
                Kind::Spatial(column) => IndexKind::Spatial {
                    column: column.clone(), partition_fields: index.spatial_partition_fields.clone(),
                },
            };
            Ok(IndexDef { name: index.name.clone(), kind })
        }).collect::<Result<_, Status>>()?,
        valid_mode: present("definition.valid_mode", def.valid_mode).map_err(field_refused)?.try_into().map_err(invalid)?,
        expires: present("definition.expires", def.expires).map_err(field_refused)?,
        place_by: match present("definition.placement", def.placement.as_ref()).map_err(field_refused)? {
            Placement::PlaceBy(_) => Some(PlaceBy::place()),
            Placement::Home(_) => None,
        },
        domain: def.domain.as_ref().map(domain_decl).transpose()?,
    };
    def.validate().map_err(|_| invalid("an invalid typed table definition"))?;
    Ok(DecodedDefinition { def, visibility, uncovered_fields })
}

pub fn definition_to_wire(def: &TableDef, visibility: Option<&str>) -> proto::TableDef {
    definition_with_coverage_to_wire(def, visibility, &std::collections::BTreeSet::new())
}

pub fn definition_with_coverage_to_wire(def: &TableDef, visibility: Option<&str>, uncovered_fields: &std::collections::BTreeSet<String>) -> proto::TableDef {
    use proto::{index_def::{total::Limit, Kind, Ordered, Total}, table_def::{Placement, VisibleBy}};
    proto::TableDef {
        table: Some(table_to_wire(&def.table)),
        columns: def.columns.iter().map(|column| proto::ColumnDef {
            name: column.name.clone(),
            r#type: Some(column_type_to_wire(&column.ty)),
            nullable: Some(column.nullable),
            backfill: column.backfill.as_ref().map(value_to_wire),
        }).collect(),
        indexes: def.indexes.iter().map(|index| proto::IndexDef {
            name: index.name.clone(),
            kind: Some(match &index.kind {
                IndexKind::Ordered { columns } => Kind::Ordered(Ordered { columns: columns.clone() }),
                IndexKind::Total { group_by, sums, keeps_erased, overflow, on_expire, bound } => Kind::Total(Total {
                    group_by: group_by.clone(), sums: sums.clone(), keeps_erased: Some(*keeps_erased),
                    limit: Some(match bound {
                        None => Limit::Unbounded(proto::Empty {}),
                        Some(bound) => Limit::Bound(proto::index_def::total::Bound {
                            sum: Some(bound.sum.clone()), max: Some(bound.max), scope: bound.scope.clone(),
                        }),
                    }),
                    on_expire: Some(match on_expire {
                        rtdb_typed::model::OnExpire::Drop => proto::index_def::total::OnExpire::Drop,
                        rtdb_typed::model::OnExpire::Fold => proto::index_def::total::OnExpire::Fold,
                    } as i32),
                    overflow: Some(match overflow {
                        Overflow::Refuse => proto::Overflow::Refuse,
                        Overflow::Clamp => proto::Overflow::Clamp,
                    } as i32),
                }),
                IndexKind::Text { column, .. } => Kind::Text(column.clone()),
                IndexKind::Vector { column, .. } => Kind::Vector(column.clone()),
                IndexKind::Spatial { column, .. } => Kind::Spatial(column.clone()),
            }),
            text_analyzer: match &index.kind {
                IndexKind::Text { analyzer, .. } if *analyzer != Default::default() => Some((*analyzer).into()),
                _ => None,
            },
            text_filter_fields: match &index.kind {
                IndexKind::Text { filter_fields, .. } => filter_fields.clone(),
                _ => Vec::new(),
            },
            vector_filter_fields: match &index.kind {
                IndexKind::Vector { filter_fields, .. } => filter_fields.clone(),
                _ => Vec::new(),
            },
            vector_recall: match &index.kind {
                IndexKind::Vector { recall, .. } => recall.map(|target| target.0),
                _ => None,
            },
            vector_model: match &index.kind {
                IndexKind::Vector { model, .. } => model.clone(),
                _ => None,
            },
            vector_router: match &index.kind {
                IndexKind::Vector { router: RouterScheme::LearnedPerPlace, .. } => proto::VectorRouter::LearnedPerPlace,
                _ => proto::VectorRouter::Unspecified,
            } as i32,
            spatial_partition_fields: match &index.kind {
                IndexKind::Spatial { partition_fields, .. } => partition_fields.clone(),
                _ => Vec::new(),
            },
        }).collect(),
        valid_mode: Some(def.valid_mode as i32),
        expires: Some(def.expires),
        visible_by: Some(match visibility {
            Some(column) => VisibleBy::Visibility(proto::table_def::Visibility { column: column.to_owned() }),
            None => VisibleBy::NoneNamed(proto::Empty {}),
        }),
        placement: Some(match &def.place_by {
            Some(_) => Placement::PlaceBy(proto::table_def::PlaceBy::default()),
            None => Placement::Home(proto::Empty {}),
        }),
        uncovered_fields: uncovered_fields.iter().cloned().collect(),
        domain: def.domain.as_ref().map(domain_decl_to_wire),
    }
}

fn domain_decl(domain: &proto::DomainDecl) -> Result<rtdb_value::domain::DomainDecl, Status> {
    let decl = rtdb_value::domain::DomainDecl {
        name: rtdb_value::domain::DomainName::new(domain.name.clone()).map_err(|_| invalid("an invalid dependency domain name"))?,
        partition: domain.partition.as_ref().map(|partition| partition.columns.clone()),
    };
    decl.validate().map_err(|_| invalid("an invalid dependency domain partition"))?;
    Ok(decl)
}

fn domain_decl_to_wire(domain: &rtdb_value::domain::DomainDecl) -> proto::DomainDecl {
    proto::DomainDecl {
        name: domain.name.as_str().to_owned(),
        partition: domain.partition.as_ref().map(|columns| proto::domain_decl::Partition { columns: columns.clone() }),
    }
}

fn column_type_to_wire(ty: &ColumnType) -> proto::ColumnType {
    use proto::column_type::{Decimal, Fields, Type, Vector};
    let ty = match ty {
        ColumnType::Bool => Type::Bool(proto::Empty {}),
        ColumnType::Int64 => Type::Int64(proto::Empty {}),
        ColumnType::Float64 => Type::Float64(proto::Empty {}),
        ColumnType::Decimal { precision, scale } => Type::Decimal(Decimal { precision: u32::from(*precision), scale: Some(u32::from(*scale)) }),
        ColumnType::Utf8 => Type::Utf8(proto::Empty {}),
        ColumnType::Binary => Type::Binary(proto::Empty {}),
        ColumnType::Timestamp => Type::Timestamp(proto::Empty {}),
        ColumnType::Id => Type::Id(proto::Empty {}),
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

pub fn filter(filter: &proto::Filter) -> Result<Filter, Status> {
    use proto::filter::Filter as Wire;
    let filters = |filters: &proto::filter::Filters| filters.filters.iter().map(self::filter).collect::<Result<Vec<_>, _>>();
    Ok(match filter.filter.as_ref().ok_or_else(|| invalid("missing typed filter"))? {
        Wire::Compare(compare) => Filter::Compare {
            column: column(compare.column.as_ref())?,
            op: match proto::CompareOp::try_from(present("filter.op", compare.op).map_err(field_refused)?).map_err(|_| invalid("unknown compare operator"))? {
                proto::CompareOp::Eq => Compare::Eq,
                proto::CompareOp::Ne => Compare::Ne,
                proto::CompareOp::Lt => Compare::Lt,
                proto::CompareOp::Le => Compare::Le,
                proto::CompareOp::Gt => Compare::Gt,
                proto::CompareOp::Ge => Compare::Ge,
            },
            value: value(compare.value.as_ref())?,
        },
        Wire::In(set) => Filter::In {
            column: column(set.column.as_ref())?,
            values: set.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
        },
        Wire::Prefix(prefix) => Filter::Prefix { column: column(prefix.column.as_ref())?, prefix: value(prefix.prefix.as_ref())? },
        Wire::IsNull(null) => Filter::IsNull(column(Some(null))?),
        Wire::Contains(contains) => Filter::Contains { column: column(contains.column.as_ref())?, value: value(contains.value.as_ref())? },
        Wire::Keyset(bound) => Filter::Keyset {
            order: order(&bound.order)?,
            key: keyset(bound.key.as_ref().ok_or_else(|| invalid("missing keyset"))?)?,
            side: match proto::KeysetSide::try_from(present("filter.side", bound.side).map_err(field_refused)?).map_err(|_| invalid("unknown keyset side"))? {
                proto::KeysetSide::After => KeysetSide::After,
                proto::KeysetSide::Through => KeysetSide::Through,
            },
        },
        Wire::And(all) => Filter::And(filters(all)?),
        Wire::Or(any) => Filter::Or(filters(any)?),
        Wire::Not(inner) => Filter::Not(Box::new(self::filter(inner)?)),
        Wire::PlaceSet(set) => Filter::PlaceSet {
            membership: indexed_membership(set)?,
            residual: set.residual.as_ref().map(|operand| self::filter(operand).map(Box::new)).transpose()?,
        },
        Wire::PlaceSetUnion(set) => {
            let selectors = set.selectors.iter().map(|selector| {
                match (&selector.exact_destination, &selector.membership, &selector.interval_set) {
                    (Some(place), None, None) if selector.family.is_empty() => {
                        Ok(PlaceSetSelector::ExactDestination(place.to_vec()))
                    }
                    (None, Some(membership), None) if !selector.family.is_empty() && membership.residual.is_none() => {
                        Ok(PlaceSetSelector::Indexed {
                            family: selector.family.to_vec(), membership: indexed_membership(membership)?,
                        })
                    }
                    (None, Some(membership), Some(set)) if selector.family.is_empty() && membership.residual.is_none()
                        && membership.ordered_selector.is_none() && membership.group.is_empty() =>
                    {
                        let intervals = set.intervals.iter().map(|interval| {
                            let range = interval.range.as_ref().ok_or_else(invalid_membership_intervals)?;
                            let (lower, upper) = membership_bounds(range)?;
                            Ok(MembershipInterval { family: interval.family.to_vec(), lower, upper })
                        }).collect::<Result<Vec<_>, Status>>()?;
                        Ok(PlaceSetSelector::IndexedIntervals {
                            registry: membership_registry(membership)?,
                            intervals: MembershipIntervalSet::new(intervals).ok_or_else(invalid_membership_intervals)?,
                        })
                    }
                    _ => Err(invalid("a union selector needs an exact destination or a family and registry interval")),
                }
            }).collect::<Result<Vec<_>, Status>>()?;
            Filter::PlaceSetUnion {
                union: PlaceSetUnion::new(selectors).ok_or_else(|| invalid("an empty place-set union"))?,
                residual: set.residual.as_ref().map(|operand| self::filter(operand).map(Box::new)).transpose()?,
            }
        }
    })
}

fn indexed_membership(set: &proto::filter::PlaceSet) -> Result<IndexedMembership, Status> {
    use proto::filter::place_set::OrderedSelector;

    if set.ordered_selector.is_some() && !set.group.is_empty() {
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

fn membership_bounds(range: &proto::filter::place_set::OrderedRange) -> Result<(Option<Vec<Value>>, Option<Vec<Value>>), Status> {
    let lower = range.lower.as_ref().map(|bound| membership_tuple(&bound.values)).transpose()?;
    let upper = range.upper.as_ref().map(|bound| membership_tuple(&bound.values)).transpose()?;
    Ok((lower, upper))
}

fn invalid_membership_intervals() -> Status {
    use crate::data::v1::{Refusal, RefusalEffect, refusal::{InvalidPredicateDetail, Reason}};
    use prost::Message;
    let detail = "Membership intervals must be nonempty, ordered and disjoint";
    let cause = InvalidPredicateDetail { code: rtdb_typed::errors::INVALID_PREDICATE.name.into(), detail: detail.into() };
    let refusal = Refusal::new(Reason::InvalidPredicate(cause), RefusalEffect::NotApplied);
    Status::with_details(tonic::Code::InvalidArgument, detail, refusal.encode_to_vec().into())
}

fn membership_registry(set: &proto::filter::PlaceSet) -> Result<MembershipRegistry, Status> {
    if set.member_column.is_empty() {
        return Err(invalid("missing membership member column"));
    }
    if set.valid.as_ref().is_some_and(|valid| valid.select.is_none()) {
        return Err(invalid("missing membership valid-time selection"));
    }
    Ok(MembershipRegistry {
        table: table(set.table.as_ref())?,
        index: set.index.clone(),
        place: set.place.to_vec(),
        valid: set.valid.as_ref().map(|valid| valid_select(Some(valid))).transpose()?,
        member_column: set.member_column.clone(),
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
    let places: BTreeSet<Vec<u8>> = rows.places.iter().map(|place| place.to_vec()).collect();
    let families: BTreeSet<Vec<u8>> = rows.families.iter().map(|family| family.to_vec()).collect();
    Ok(Predicate {
        table: table(predicate.table.as_ref())?,
        places,
        families,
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

/// The overlays that the queries of a read bring.
fn overlays(queries: &[proto::Query]) -> impl Iterator<Item = &proto::query::Staged> {
    queries.iter().flat_map(|query| {
        let components = match &query.shape {
            Some(proto::query::Shape::Fuse(fuse)) => fuse.components.as_slice(),
            _ => &[],
        };
        let joined = match &query.shape {
            Some(proto::query::Shape::SpatialJoin(join)) => join.right.as_ref().and_then(|right| right.staged.as_ref()),
            Some(proto::query::Shape::NearestJoin(join)) => join.right.as_ref().and_then(|right| right.staged.as_ref()),
            _ => None,
        };
        query.staged.iter().chain(joined).chain(components.iter().filter_map(|component| component.staged.as_ref()))
    })
}

/// The memory that the values of the overlays of `queries` take once they are built, which a caller charges first. It counts
/// them and builds none: one bit of a packed list becomes a whole value. What passes the limit of [`queries`] is not counted, because
/// it is refused before a value is built.
pub fn overlay_room(queries: &[proto::Query]) -> usize {
    let held = overlays(queries).fold(0, |held, staged| wire_ipc::staged_weight(&staged.arrow_ipc, held));
    held.min(2 * MAX_STAGED_BYTES).saturating_mul(std::mem::size_of::<Value>())
}

pub fn queries(queries: &[proto::Query]) -> Result<Vec<DecodedQuery>, Status> {
    if queries.len() > MAX_QUERIES {
        return Err(invalid("too many typed queries"));
    }
    let (legacy_edits, bytes) = overlays(queries).fold((0usize, 0usize), |(edits, bytes), staged| {
        (edits.saturating_add(staged.instant_series.len()).saturating_add(staged.additions.len()).saturating_add(staged.retractions.len()), bytes.saturating_add(staged.encoded_len()))
    });
    if legacy_edits > MAX_STAGED_EDITS || bytes > MAX_STAGED_BYTES {
        return Err(invalid("staged overlays exceed the read's edit or byte limit"));
    }
    let mut held = 0;
    let decoded: Vec<DecodedQuery> = queries.iter().map(|query| query_beside(query, &mut held)).collect::<Result<_, _>>()?;
    let total_edits: usize = decoded.iter().map(|q| {
        let fuse_edits: usize = match &q.query.shape {
            Shape::Fuse { components, .. } => components.iter().map(|c| c.staged.changes().count()).sum(),
            Shape::SpatialJoin { right, .. } | Shape::NearestJoin { right, .. } => right.staged.changes().count(),
            _ => 0,
        };
        q.query.staged.changes().count().saturating_add(fuse_edits)
    }).sum();
    if total_edits > MAX_STAGED_EDITS {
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
    PlaceWide,
    /// The sealed dependency.
    Derived(&'a [u8]),
}

impl<'a> FootprintWitness<'a> {
    pub fn sealed(token: Option<&'a [u8]>) -> Self {
        token.map_or(Self::PlaceWide, Self::Derived)
    }

    /// The part of a composed answer, which no token of the whole covers.
    pub fn of_component(self) -> Self {
        match self {
            Self::Unasked => Self::Unasked,
            Self::PlaceWide | Self::Derived(_) => Self::PlaceWide,
        }
    }
}

pub fn footprint_to_wire<D>(footprint: &ReadFootprint<D>, witness: FootprintWitness<'_>) -> proto::ReadFootprint {
    use proto::read_footprint::Dependency;
    let (dependency, witness) = match witness {
        FootprintWitness::Unasked => (Dependency::Unwitnessed(proto::Empty {}), None),
        FootprintWitness::PlaceWide => (Dependency::PlaceWide(proto::Empty {}), None),
        FootprintWitness::Derived(token) => (Dependency::Derived(Bytes::copy_from_slice(token)), Some(token)),
    };
    carried::footprint_message(table_to_wire(&footprint.table), FootprintRow {
        rows: SelectorRow { places: encode::keys_to_wire(&footprint.places), families: encode::keys_to_wire(&footprint.families) },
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
    use rtdb_typed::{query::VectorRoute, read::ExactFallback};
    let route = match served.route {
        VectorRoute::Unknown => Route::Unknown,
        VectorRoute::Flat => Route::Flat,
        VectorRoute::Fallback(ExactFallback::ReaderLabels) => Route::ReaderLabels,
        VectorRoute::Fallback(ExactFallback::NoActiveRouter) => Route::NoActiveRouter,
        VectorRoute::Router => Route::Router,
    };
    proto::VectorServed {
        route: route as i32,
        mode: mode as i32, recall_target, exact: served.exact, bound: served.bound.0, examined: served.examined, beyond: served.beyond,
        after_approximate: Some(served.after_approximate),
    }
}

/// `held` is the weight of the overlays of the read so far. This one is added before a value of it is built.
fn staged(staged: &proto::query::Staged, held: &mut usize) -> Result<Staged, Status> {
    if !staged.instant_series.is_empty() {
        if !staged.arrow_ipc.is_empty() || !staged.additions.is_empty() || !staged.retractions.is_empty() {
            return Err(invalid("series edits cannot be mixed with row replacements"));
        }
        let mut overlay = Staged::default();
        overlay.instant_series = staged.instant_series.iter().map(instant_edit).collect::<Result<_, _>>()?;
        return Ok(overlay);
    }
    if !staged.arrow_ipc.is_empty() {
        if !staged.additions.is_empty() || !staged.retractions.is_empty() {
            return Err(invalid("staged overlay cannot carry both protobuf rows and arrow_ipc"));
        }
        let (decoded, edits) = wire_ipc::decode_staged(&staged.arrow_ipc, held)?;
        if edits > MAX_STAGED_EDITS {
            return Err(invalid("staged overlays exceed the read's edit or byte limit"));
        }
        return Ok(decoded);
    }
    let additions = staged.additions.iter().map(typed_row).collect::<Result<Vec<_>, _>>()?;
    let retractions = staged.retractions.iter().map(|key| (key.place.to_vec(), key.id.to_vec())).collect();
    Staged::new(additions, retractions).map_err(invalid_request_status)
}

fn typed_row(row: &proto::query::staged::Row) -> Result<Row, Status> {
    let key = row.key.as_ref().ok_or_else(|| invalid("missing typed row key"))?;
    let mut columns = BTreeMap::new();
    for field in &row.columns {
        if columns.insert(field.name.clone(), value(field.value.as_ref())?).is_some() {
            return Err(invalid("duplicate typed row column"));
        }
    }
    let valid = ValidTime::new(row.valid_from_micros.unwrap_or(i64::MIN), row.valid_to_micros)
        .ok_or_else(|| invalid("an empty typed valid-time range"))?;
    Ok(Row {
        id: key.id.to_vec(), place: key.place.to_vec(), units: row.units.iter().map(|unit| unit.to_vec()).collect(),
        valid, expires: row.expires_micros, columns,
    })
}

/// A public query and the continuation that its database must authenticate before executing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedQuery {
    pub query: Query,
    pub section_after: Option<SealedSectionCursor>,
}

pub fn query(query: &proto::Query) -> Result<DecodedQuery, Status> { query_beside(query, &mut 0) }

/// Decodes a query of a read whose overlays so far weigh `held`.
fn query_beside(query: &proto::Query, held: &mut usize) -> Result<DecodedQuery, Status> {
    use proto::{query::Shape as Wire, measure::Measure as WireMeasure};
    let shape = match query.shape.as_ref().ok_or_else(|| invalid("missing query shape"))? {
        Wire::Describe(describe) => {
            if query.predicate.is_some() || query.staged.is_some() || query.section_after.is_some() {
                return Err(invalid("Describe selects only a table"));
            }
            return Ok(DecodedQuery {
                query: Read::Describe { table: table(describe.table.as_ref())? }.into(),
                section_after: None,
            });
        }
        Wire::Rows(rows) => Shape::Rows {
            project: projection(rows.project.as_ref()),
            order: order(&rows.order)?,
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
        },
        Wire::UnitRows(rows) => Shape::UnitRows {
            project: projection(rows.project.as_ref()),
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
        },
        Wire::InstantSeries(rows) => Shape::InstantSeries {
            ids: rows.ids.iter().map(|id| id.to_vec()).collect(),
            prefix: rows.prefix.as_ref().map(|p| p.to_vec()),
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
        },
        Wire::PrimaryRows(rows) => Shape::PrimaryRows {
            project: projection(rows.project.as_ref()),
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
            include_system_from: rows.include_system_from,
        },
        Wire::StrictScan(scan) => {
            let cells = scan.cells.as_ref().ok_or_else(|| invalid("a strict scan needs a cell window"))?;
            Shape::StrictScan {
                cells: rtdb_domain::cell::CellRange::new(present("strict_scan.cells.start", cells.start).map_err(field_refused)?, cells.end)
                    .map_err(|_| invalid("a strict scan needs a nonempty cell window"))?,
                project: projection(scan.project.as_ref()),
                limit: scan.limit,
            }
        }
        Wire::FamilySubjects(_) => return Err(invalid("a family subject scan requires the family Read path")),
        Wire::Count(_) => Shape::Count,
        Wire::CompleteCount(_) => Shape::CompleteCount,
        Wire::LiveMin(minimum) => Shape::LiveMin { index: minimum.index.clone(), column: minimum.column.clone() },
        Wire::EmptyRange(range) => Shape::EmptyRange {
            index: range.index.clone(),
            after: rtdb_value::coord::Version(present("empty_range.after", range.after).map_err(field_refused)?),
            lower: range.lower.to_vec(), upper: range.upper.to_vec(),
        },
        Wire::FirstExpiry(first) => Shape::FirstExpiry {
            after: present("first_expiry.after_micros", first.after_micros).map_err(field_refused)?, through: first.through_micros,
        },
        Wire::CountContributors(request) => Shape::CountContributors(rtdb_typed::count_contributors::Request {
            handle: request.handle.to_vec(), answer_recipe: request.answer_recipe.to_vec(),
            columns: request.columns.iter().cloned().collect(),
            after: request.after.as_ref().map(answer::contributor_position_from_wire).transpose()?,
        }),
        Wire::Aggregate(aggregate) | Wire::CompleteGroups(aggregate) => {
            let group_by = aggregate.group_by.clone();
            let measures = aggregate.measures.iter().map(|measure| Ok(match measure.measure.as_ref().ok_or_else(|| invalid("missing measure"))? {
                WireMeasure::Count(_) => Measure::Count,
                WireMeasure::Sum(column) => Measure::Sum(column.clone()),
                WireMeasure::Min(column) => Measure::Min(column.clone()),
                WireMeasure::Max(column) => Measure::Max(column.clone()),
            })).collect::<Result<_, Status>>()?;
            if matches!(query.shape, Some(Wire::CompleteGroups(_))) {
                Shape::CompleteGroups { group_by, measures }
            } else {
                Shape::Aggregate { group_by, measures }
            }
        }
        Wire::Total(total) => Shape::Total {
            index: total.index.clone(),
            group: total.group.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
            frame: total.frame.as_ref().map(|frame| Ok::<_, Status>(rtdb_index::total::TotalFrame {
                live_at: rtdb_value::timestamp::Timestamp(
                    present("total.frame.live_at_micros", frame.live_at_micros).map_err(field_refused)?,
                ),
                moving_valid_time: present("total.frame.moving_valid_time", frame.moving_valid_time).map_err(field_refused)?,
            })).transpose()?,
        },
        Wire::Text(text) => text_shape(text)?,
        Wire::Vector(vector) => vector_shape(vector)?,
        Wire::Spatial(spatial) => spatial_shape(spatial)?,
        Wire::Fuse(fuse) => {
            use proto::query::fuse::component::Rank;
            if query.predicate.is_some() || query.staged.is_some() || query.section_after.is_some()
                || !(2..=MAX_FUSE_COMPONENTS).contains(&fuse.components.len())
            {
                return Err(invalid("a fuse names 2 to 32 components, each with its own selection"));
            }
            let components = fuse.components.iter().map(|component| {
                let rank = match component.rank.as_ref().ok_or_else(|| invalid("missing fusion ranking"))? {
                    Rank::Text(probe) if probe.after.is_none() && probe.project.is_none() && probe.limit == 0 =>
                        FuseRank::Text { index: probe.index.clone(), query: probe.query.clone() },
                    Rank::Vector(probe) if probe.after.is_none() && probe.project.is_none() && probe.limit == 0 =>
                        FuseRank::Vector { index: probe.index.clone(), vector: probe.vector.iter().copied().map(F32).collect(),
                            near: nearness(probe.nearness.as_ref())?, within: probe.within.map(F64) },
                    _ => return Err(invalid("fusion probes leave projection, cut and depth unset")),
                };
                let project = match component.project.as_ref().and_then(|p| p.projection.as_ref()) {
                    Some(proto::projection::Projection::All(_)) => Projection::All,
                    Some(proto::projection::Projection::Columns(columns)) => {
                        let fields: BTreeSet<_> = columns.names.iter().cloned().collect();
                        if fields.len() != columns.names.len() {
                            return Err(invalid("duplicate fusion projection column"));
                        }
                        Projection::Columns(fields)
                    },
                    _ => return Err(invalid("each fusion component needs an explicit live projection")),
                };
                Ok(FuseComponent {
                    project,
                    predicate: Predicate {
                        table: table(component.table.as_ref())?,
                        places: component.places.iter().map(|place| place.to_vec()).collect(),
                        families: component.families.iter().map(|family| family.to_vec()).collect(),
                        valid: valid_select(component.valid.as_ref())?,
                        filter: component.filter.as_ref().map(filter).transpose()?,
                    },
                    rank, weight: F64(present("fuse.weight", component.weight).map_err(field_refused)?),
                    staged: component.staged.as_ref().map(|edits| staged(edits, held)).transpose()?.unwrap_or_default(),
                })
            }).collect::<Result<Vec<_>, Status>>()?;
            Shape::Fuse {
                components, limit: fuse.limit,
                after: fuse.after.as_ref().map(ranked_cursor).transpose()?,
            }
        }
        Wire::SpatialJoin(join) => {
            use proto::query::spatial_join::Area;
            let right = join.right.as_ref().ok_or_else(|| invalid("a spatial join names its right side"))?;
            Shape::SpatialJoin {
                index: join.index.clone(),
                area: match join.area.as_ref().ok_or_else(|| invalid("missing spatial area"))? {
                    Area::Within(area) => within(area)?,
                    Area::Near(area) => near(area)?,
                    Area::Intersects(intersects) if intersects.wkb.len() <= MAX_WKB_BYTES => SpatialArea::Intersects {
                        wkb: intersects.wkb.to_vec(), distance_m: intersects.distance_m.map(F64),
                    },
                    Area::Intersects(_) => return Err(invalid("spatial WKB exceeds 1 MiB")),
                    Area::Knn(area) => knn(area)?,
                },
                right: join_right(right, held)?,
                distance_m: join.distance_m.map(F64),
                project: projection(join.project.as_ref()),
                limit: join.limit,
                after: join.after.as_ref().map(join_cursor).transpose()?,
            }
        }
        Wire::NearestJoin(join) => {
            use proto::query::nearest_join::Left;
            let left = match join.left.as_ref().ok_or_else(|| invalid("a correlated nearest read names its left ranking"))? {
                Left::Text(text) => text_shape(text)?,
                Left::Vector(vector) => vector_shape(vector)?,
                Left::Spatial(spatial) => spatial_shape(spatial)?,
            };
            Shape::NearestJoin {
                left: Box::new(left),
                origin: join.origin.clone(),
                right: join_right(join.right.as_ref().ok_or_else(|| invalid("a correlated nearest read names its right side"))?, held)?,
                radius_m: said("nearest_join.radius_m", join.radius_m)?,
                per: join.per,
                after: join.after.as_ref().map(join_cursor).transpose()?,
            }
        }
    };
    let section_after = query.section_after.as_ref().map(SealedSectionCursor::from_wire).transpose()?;
    if section_after.is_some() && !supports_section_cursor(&shape) {
        return Err(invalid("the section cursor must accompany a section-paged query"));
    }
    let representative = match &shape {
        Shape::Fuse { components, .. } => components.first()
            .ok_or_else(|| invalid("a fuse names its components"))?.predicate.clone(),
        _ => predicate(query.predicate.as_ref())?,
    };
    let query = Query {
        predicate: representative, shape,
        staged: query.staged.as_ref().map(|edits| staged(edits, held)).transpose()?.unwrap_or_default(),
        section_after: None,
    };
    if matches!(query.shape, Shape::Fuse { .. }) { query.check_fuse().map_err(tonic::Status::invalid_argument)?; }
    Ok(DecodedQuery { query, section_after })
}

fn supports_section_cursor(shape: &Shape) -> bool {
    matches!(shape, Shape::Rows { .. } | Shape::StrictScan { .. } | Shape::Count | Shape::CountContributors(_) | Shape::Aggregate { .. })
}

/// The existing authenticated section cursor, carried unchanged between replies and requests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedSectionCursor {
    cut: Cut,
    time_micros: Option<i64>,
    token: Bytes,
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

pub fn ranked_cursor(cursor: &proto::RankedCursor) -> Result<RankedCursor, Status> {
    let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a ranked cursor must name its cut"))?;
    let cut = cut.told().map_err(|refused| invalid_request_status(format!("the cut of a ranked cursor: {refused}")))?;
    let (Some(score), Some(cell), Some(ordinal), Some(valid_from)) = (cursor.score, cursor.cell, cursor.ordinal, cursor.valid_from_micros) else {
        return Err(invalid("a ranked cursor must name each part of its position"));
    };
    if !score.is_finite() || score < 0.0
        || !(1..=MAX_KEY_BYTES).contains(&cursor.id.len()) || !(1..=MAX_KEY_BYTES).contains(&cursor.place.len())
    {
        return Err(invalid("a ranked cursor must name a finite score, id and place"));
    }
    Ok(RankedCursor {
        cut: Cut::new(cut.database, cut.position),
        generation: cursor.generation.as_ref().try_into().map_err(|_| invalid("a ranked cursor generation must hold 32 bytes"))?,
        ranking: cursor.ranking.as_ref().try_into().map_err(|_| invalid("a ranked cursor ranking must hold 32 bytes"))?,
        position: RankedPosition {
            table: cursor.table.as_ref().map(|name| table(Some(name))).transpose()?,
            score: F64(score),
            cell,
            id: cursor.id.to_vec(),
            place: cursor.place.to_vec(),
            version: rtdb_value::coord::Version(cursor.version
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

fn spatial_shape(spatial: &proto::query::Spatial) -> Result<Shape, Status> {
    use proto::query::spatial::Area;
    Ok(Shape::Spatial {
        index: spatial.index.clone(),
        area: match spatial.area.as_ref().ok_or_else(|| invalid("missing spatial area"))? {
            Area::Within(area) => within(area)?,
            Area::Near(area) => near(area)?,
            Area::Intersects(intersects) if intersects.wkb.len() <= MAX_WKB_BYTES => SpatialArea::Intersects {
                wkb: intersects.wkb.to_vec(), distance_m: intersects.distance_m.map(F64),
            },
            Area::Intersects(_) => return Err(invalid("spatial WKB exceeds 1 MiB")),
            Area::Knn(area) => knn(area)?,
        },
        project: projection(spatial.project.as_ref()),
        limit: spatial.limit,
        after: spatial.after.as_ref().map(ranked_cursor).transpose()?,
    })
}

/// A coordinate or a radius of a query. Zero is a place on the earth, so one that was left out is refused.
fn said(field: &'static str, wire: Option<f64>) -> Result<F64, Status> {
    present(field, wire).map(F64).map_err(field_refused)
}

fn within(area: &proto::query::Within) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Within {
        west: said("within.west", area.west)?, south: said("within.south", area.south)?,
        east: said("within.east", area.east)?, north: said("within.north", area.north)?,
    })
}

fn near(area: &proto::query::Near) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Near {
        lon: said("near.lon", area.lon)?, lat: said("near.lat", area.lat)?, radius_m: said("near.radius_m", area.radius_m)?,
    })
}

fn knn(area: &proto::query::Knn) -> Result<SpatialArea, Status> {
    Ok(SpatialArea::Knn { lon: said("knn.lon", area.lon)?, lat: said("knn.lat", area.lat)? })
}

fn join_right(right: &proto::query::spatial_join::Right, held: &mut usize) -> Result<JoinRight, Status> {
    Ok(JoinRight {
        predicate: Predicate {
            table: table(right.table.as_ref())?,
            places: right.places.iter().map(|place| place.to_vec()).collect(),
            families: right.families.iter().map(|family| family.to_vec()).collect(),
            valid: valid_select(right.valid.as_ref())?,
            filter: right.filter.as_ref().map(filter).transpose()?,
        },
        index: right.index.clone(),
        project: projection(right.project.as_ref()),
        staged: right.staged.as_ref().map(|edits| staged(edits, held)).transpose()?.unwrap_or_default(),
    })
}

pub fn join_cursor(cursor: &proto::query::JoinCursor) -> Result<rtdb_typed::query::JoinCursor, Status> {
    let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a join cursor must name its cut"))?;
    let cut = cut.told().map_err(|refused| invalid_request_status(format!("the cut of a join cursor: {refused}")))?;
    Ok(rtdb_typed::query::JoinCursor {
        cut: Cut::new(cut.database, cut.position),
        generation: cursor.generation.as_ref().try_into().map_err(|_| invalid("a join cursor generation must hold 32 bytes"))?,
        left: cursor.left.as_ref().map(ranked_cursor).transpose()?,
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
        id: Bytes::copy_from_slice(&cursor.position.id),
        place: Bytes::copy_from_slice(&cursor.position.place),
        version: Some(cursor.position.version.0),
        ordinal: Some(cursor.position.ordinal),
        valid_from_micros: Some(cursor.position.valid_from),
    }
}

/// Resolves continuations before routing so the catalog and a replica both serve the same exact cut.
#[cfg(test)]
pub fn pin_typed_read(request: &mut proto::ReadRequest) -> Result<(), Status> {
    if let Some(cut) = typed_read_cursor_cut(request)? {
        request.selector = ReadAt::Exact(cut.position()).to_wire();
        request.identity = Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&cut.database_id())));
    }
    Ok(())
}

/// Whether a query goes on from an earlier page at the cut of that page.
pub fn continues(queries: &[proto::Query]) -> bool {
    use proto::query::Shape;
    queries.iter().any(|query| query.section_after.is_some() || match &query.shape {
        Some(Shape::Text(text)) => text.after.is_some(),
        Some(Shape::Vector(vector)) => vector.after.is_some(),
        Some(Shape::Spatial(spatial)) => spatial.after.is_some(),
        Some(Shape::Fuse(fuse)) => fuse.after.is_some(),
        Some(Shape::SpatialJoin(join)) => join.after.is_some(),
        Some(Shape::NearestJoin(join)) => join.after.is_some(),
        _ => false,
    })
}

/// Resolves the exact cut named by the continuations without changing the encoded request.
pub fn typed_read_cursor_cut(request: &proto::ReadRequest) -> Result<Option<Cut>, Status> {
    use proto::query::Shape;
    const CUT_AGREEMENT: &str = "a cursor must agree with the exact cut of the read";
    let at = ReadAt::from_wire(request.selector.as_ref());
    let mut cuts = CursorCuts::default();
    for query in &request.queries {
        let ranked = match &query.shape {
            Some(Shape::Text(text)) => text.after.as_ref(),
            Some(Shape::Vector(vector)) => vector.after.as_ref(),
            Some(Shape::Spatial(spatial)) => spatial.after.as_ref(),
            Some(Shape::Fuse(fuse)) => fuse.after.as_ref(),
            Some(Shape::SpatialJoin(_) | Shape::NearestJoin(_)) => None,
            Some(Shape::Rows(_) | Shape::UnitRows(_) | Shape::InstantSeries(_) | Shape::PrimaryRows(_) | Shape::StrictScan(_) | Shape::FamilySubjects(_) | Shape::Count(_) | Shape::CompleteCount(_) | Shape::CountContributors(_) | Shape::Aggregate(_) | Shape::CompleteGroups(_) | Shape::LiveMin(_) | Shape::EmptyRange(_) | Shape::FirstExpiry(_) | Shape::Total(_) | Shape::Describe(_)) | None => None,
        };
        let joined = match &query.shape {
            Some(Shape::SpatialJoin(join)) => join.after.as_ref(),
            Some(Shape::NearestJoin(join)) => join.after.as_ref(),
            _ => None,
        };
        let intent = match (ranked, joined, &query.section_after) {
            (Some(after), None, None) => CursorCut::Ranked(ranked_cursor(after)?.cut),
            // A join cursor names the join's one cut, as a ranked cursor does.
            (None, Some(after), None) => CursorCut::Ranked(join_cursor(after)?.cut),
            (None, None, Some(after)) if matches!(query.shape, Some(Shape::Rows(_) | Shape::StrictScan(_) | Shape::Count(_) | Shape::CountContributors(_) | Shape::Aggregate(_))) =>
                CursorCut::Section(SealedSectionCursor::from_wire(after)?.cut()),
            (None, None, None) => continue,
            _ => return Err(invalid("the section cursor must accompany a section-paged query")),
        };
        cuts.include(intent, request.named_database()).map_err(|_| invalid(CUT_AGREEMENT))?;
    }
    if cuts.common().is_some() {
        match at {
            ReadAt::Head => {}
            ReadAt::Exact(position) => {
                cuts.require_exact(Version(position)).map_err(|error| {
                    if error.is(&Kind::Conflict(ConflictKind::RankedContinuationStale)) {
                        rtdb_wire::grpc::anomaly(error)
                    } else {
                        invalid(CUT_AGREEMENT)
                    }
                })?;
            }
            ReadAt::AtLeast(_) | ReadAt::Speculative => return Err(invalid(CUT_AGREEMENT)),
        }
    }
    Ok(cuts.common())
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
        assert!(staged(&wire(honest.to_vec()), &mut 0).is_ok());

        // The schema's message, then the prefix of the batch's message.
        let schema = u32::from_le_bytes(honest[4..8].try_into().unwrap()) as usize;
        let batch = 8 + schema + 8;
        let message = arrow_ipc::root_as_message(&honest[batch..]).unwrap();
        let slot = usize::from(message._tab.vtable().get(arrow_ipc::Message::VT_BODYLENGTH));
        let at = batch + message._tab.loc() + slot;
        assert!(slot != 0 && honest[at..at + 8] == message.bodyLength().to_le_bytes());
        for stated in [1i64 << 46, i64::MAX, -1] {
            let mut bytes = honest.to_vec();
            bytes[at..at + 8].copy_from_slice(&stated.to_le_bytes());
            let refused = staged(&wire(bytes), &mut 0).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{stated}");
        }
    }

    /// Each of these holds an honest number of bytes and asks for far more memory: zeros that were packed, columns that share
    /// one buffer, and a list with a bit for each value.
    #[test]
    fn an_overlay_that_grows_when_it_is_read_is_refused() {
        use arrow_array::{ArrayRef, BinaryArray, BooleanArray, ListArray, RecordBatch, StringArray};
        use arrow_ipc::{CompressionType, MetadataVersion, writer::{IpcWriteOptions, StreamWriter}};
        use arrow_schema::{DataType, Field, Schema};
        use rtdb_typed::model::{ID, PLACE, UNITS};
        use std::sync::Arc;

        let batch = |more: Vec<(Field, ArrayRef)>| {
            let units: ArrayRef = Arc::new(ListArray::new(
                Arc::new(Field::new("item", DataType::Binary, false)), arrow_buffer::OffsetBuffer::from_lengths([0]),
                Arc::new(BinaryArray::from(Vec::<&[u8]>::new())), None,
            ));
            let own = [
                (Field::new(ID, DataType::Binary, false), Arc::new(BinaryArray::from(vec![b"id".as_slice()])) as ArrayRef),
                (Field::new(PLACE, DataType::Binary, false), Arc::new(BinaryArray::from(vec![b"place".as_slice()])) as ArrayRef),
                (Field::new("_retract", DataType::Boolean, false), Arc::new(BooleanArray::from(vec![false])) as ArrayRef),
                (Field::new(UNITS, units.data_type().clone(), false), units),
            ];
            let (fields, columns): (Vec<_>, Vec<_>) = own.into_iter().chain(more).unzip();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
        };
        let mut held = 0;
        let mut read = |batch: &RecordBatch, compression| {
            let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).unwrap().try_with_compression(compression).unwrap();
            let mut writer = StreamWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).unwrap();
            writer.write(batch).unwrap();
            staged(&proto::query::Staged { arrow_ipc: writer.into_inner().unwrap().into(), ..Default::default() }, &mut held)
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
        // Three that pass alone do not pass in one read.
        let overlay = |batch: &RecordBatch| {
            let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
            writer.write(batch).unwrap();
            proto::Query { staged: Some(proto::query::Staged { arrow_ipc: writer.into_inner().unwrap().into(), ..Default::default() }), ..Default::default() }
        };
        let [one, two] = [1, 2].map(|count| overlay_room(&vec![overlay(&batch(vec![flags(900_000)])); count]));
        assert!(one >= 900_000 * std::mem::size_of::<Value>() && two == 2 * one);
        for _ in 0..2 { assert!(read(&batch(vec![flags(900_000)]), None).is_ok()); }
        assert!(read(&batch(vec![flags(900_000)]), None).err().unwrap().message().contains(limit));
        assert!(read(&batch(vec![flags(4 << 20)]), None).err().unwrap().message().contains(limit));
        assert!(read(&batch(vec![text(2 << 20)]), None).err().unwrap().message().contains(limit));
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
        let refused = |wire: &proto::Filter| filter(wire).unwrap_err().code() == tonic::Code::InvalidArgument;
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
            placement: Some(proto::table_def::Placement::Home(proto::Empty {})), ..Default::default()
        }
    }

    #[test]
    fn stage_and_describe_round_trip_without_row_selection() {
        let table = TableName::new("app", "notes").unwrap();
        let def = definition(&bare(&table)).unwrap().def;
        let lease = StageLease { owner: b"owner".to_vec(), expires_at_micros: 300 };
        let request = prepare_index_to_wire(&def, &lease);
        let Some(proto::mutation::Op::PrepareIndex(wire)) = request.op else { panic!("stage") };
        assert_eq!(prepare_index(&wire).unwrap(), Mutation::PrepareIndex { def: def.clone(), lease });

        let query = describe_to_wire(&table);
        let decoded = self::query(&query).unwrap();
        assert_eq!(decoded.query, Query::from(Read::Describe { table }));
        assert_eq!(query_to_wire(&decoded.query, None).unwrap(), query);

        let code = || rtdb_index::errors::SECTION_MISSING.name.to_owned();
        for failure in [None, Some(StageFailure::Waits { code: code() }), Some(StageFailure::Final { code: code(), row: Iid([7; 16]) })] {
            let answer = Described {
                def: def.clone(), added: BTreeMap::from([("added".into(), 5)]),
                uncovered_fields: ["added".into()].into(),
                staged: vec![DescribedStage {
                    name: "by_added".into(), identity: [2; 32], owner: b"owner".to_vec(), expires_at_micros: 300,
                    coverage: SectionCoverage { held: 7, missing: 2, owners: 3 },
                    failure,
                }],
            };
            assert_eq!(described(&described_to_wire(&answer)).unwrap(), answer);
        }
    }

    #[test]
    fn a_public_definition_round_trips_its_presence_only_placement() {
        let table = TableName::new("app", "placed").unwrap();
        let wire = proto::TableDef {
            placement: Some(proto::table_def::Placement::PlaceBy(proto::table_def::PlaceBy::default())),
            ..bare(&table)
        };
        let DecodedDefinition { def, .. } = definition(&wire).unwrap();
        assert_eq!(def.place_by, Some(PlaceBy::place()));
        assert_eq!(definition_to_wire(&def, None), wire);
        assert_eq!(definition(&bare(&table)).unwrap().def.place_by, None);
        for (field, lost) in [
            ("definition.placement", proto::TableDef { placement: None, ..wire.clone() }),
            ("definition.visible_by", proto::TableDef { visible_by: None, ..wire.clone() }),
            ("definition.valid_mode", proto::TableDef { valid_mode: None, ..wire.clone() }),
            ("definition.expires", proto::TableDef { expires: None, ..wire }),
        ] {
            assert_eq!(definition(&lost).unwrap_err().message(), format!("{field} is missing"));
        }
    }

    #[test]
    fn a_public_definition_round_trips_vector_router_and_spatial_partition() {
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
                vector_router: proto::VectorRouter::LearnedPerPlace as i32,
                vector_model: Some("embed/v2".into()), ..Default::default()
            }, proto::IndexDef {
                name: "by_p".into(), kind: Some(proto::index_def::Kind::Spatial("p".into())),
                spatial_partition_fields: vec!["region".into()], ..Default::default()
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
        invalid_wire.indexes[1].spatial_partition_fields.push("region".into());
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
                score: F64(0.75), cell: 5, id: b"a".to_vec(), place: b"tenant".to_vec(),
                version: rtdb_value::coord::Version(20), ordinal: 7, valid_from: -10,
            },
        };
        let after = ranked_cursor_to_wire(&cursor);
        assert_eq!(ranked_cursor(&after).unwrap(), cursor);
        let mut retired = after.clone();
        retired.version = None;
        assert!(ranked_cursor(&retired).is_err());
        use proto::query::{Fuse, Shape, Spatial, Text, Vector};
        for shape in [
            Shape::Text(Text { after: Some(after.clone()), ..Default::default() }),
            Shape::Vector(Vector { after: Some(after.clone()), ..Default::default() }),
            Shape::Spatial(Spatial { after: Some(after.clone()), ..Default::default() }),
            Shape::Fuse(Fuse { after: Some(after), ..Default::default() }),
        ] {
            let mut request = proto::ReadRequest {
                queries: vec![proto::Query { shape: Some(shape), ..Default::default() }],
                ..Default::default()
            };
            pin_typed_read(&mut request).unwrap();
            assert_eq!(ReadAt::from_wire(request.selector.as_ref()), ReadAt::Exact(21));
            assert_eq!(request.named_database(), Some(&[1; 16][..]));
            request.selector = ReadAt::AtLeast(20).to_wire();
            assert!(pin_typed_read(&mut request).is_err());
            request.selector = ReadAt::Exact(22).to_wire();
            let stale = pin_typed_read(&mut request).unwrap_err();
            let error = rtdb_wire::grpc::decode_status_anomaly(&stale).unwrap();
            use rtdb_value::error::{ConflictKind, Kind, OutcomeEffect};
            assert_eq!(error.kind, Kind::Conflict(ConflictKind::RankedContinuationStale));
            assert_eq!(error.effect(), OutcomeEffect::NotApplied);
            request.identity = Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&[9; 16])));
            let invalid = pin_typed_read(&mut request).unwrap_err();
            assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
            let refusal = proto::Refusal::decode(invalid.details()).unwrap();
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::InvalidRequest(_))));
        }
    }

    #[test]
    fn a_section_cursor_routes_to_its_database_and_exact_cut() {
        let mut request = proto::ReadRequest {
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
        assert_eq!(ReadAt::from_wire(request.selector.as_ref()), ReadAt::Exact(17));
        assert_eq!(request.named_database(), Some(&[2; 16][..]));
        request.selector = ReadAt::Exact(18).to_wire();
        assert!(pin_typed_read(&mut request).is_err());
    }

    #[test]
    fn read_request_record_answers_defaults_false_and_round_trips_wire() {
        use prost::Message;

        let default_req = proto::ReadRequest::default();
        assert!(!default_req.record_answers);

        let transactional_req = proto::ReadRequest {
            database: "orders".into(),
            record_answers: true,
            ..Default::default()
        };
        let encoded = transactional_req.encode_to_vec();
        let decoded = proto::ReadRequest::decode(encoded.as_slice()).unwrap();
        assert!(decoded.record_answers);
        assert_eq!(decoded.database, "orders");
    }
}

pub fn group_to_wire(group: &Group) -> proto::Group {
    proto::Group { key: group.key.iter().map(value_to_wire).collect(), measures: group.measures.iter().map(value_to_wire).collect() }
}

pub enum ChangeSelection {
    Rows(Selection),
    Indexed(rtdb_typed::interest::IndexedSelection),
}

/// Decode a selection for consumers that project literal row destinations.
pub fn selection(selection: &proto::Selection) -> Result<Selection, Status> {
    match change_selection(selection)? {
        ChangeSelection::Rows(selection) => Ok(selection),
        ChangeSelection::Indexed(_) => Err(invalid("an indexed place set requires a registry observation")),
    }
}

pub fn change_projection(selection: &proto::Selection) -> Result<ChangeProjection, Status> {
    match (selection.ids_only, &selection.columns) {
        (false, None) => Ok(ChangeProjection::Full),
        (true, None) => Ok(ChangeProjection::Ids),
        (false, Some(columns)) if columns.names.is_sorted_by(|before, after| before < after)
            && columns.names.iter().all(|name| rtdb_typed::model::declared_identifier(name)) =>
                Ok(ChangeProjection::Columns(columns.names.iter().cloned().collect())),
        _ => Err(invalid("invalid change projection")),
    }
}

pub fn change_selection(selection: &proto::Selection) -> Result<ChangeSelection, Status> {
    let keyable = |bytes: &[u8]| bytes.len() <= usize::from(u16::MAX);
    let rows = carried::selected(selection);
    if !rows.places.iter().chain(rows.families).all(|bytes| keyable(bytes)) {
        return Err(invalid("a selected place or family is longer than any key holds"));
    }
    let selection = Selection {
        table: table(selection.table.as_ref())?,
        places: rows.places.iter().map(|place| place.to_vec()).collect(),
        families: rows.families.iter().map(|family| family.to_vec()).collect(),
        filter: selection.filter.as_ref().map(filter).transpose()?,
        projection: change_projection(selection)?,
    };
    if selection.filter.as_ref().is_some_and(Filter::contains_place_set) {
        if let Some(rows) = selection.literal_union() { return Ok(ChangeSelection::Rows(rows)); }
        return rtdb_typed::interest::IndexedSelection::new(selection).map(ChangeSelection::Indexed)
            .ok_or_else(|| invalid("a change interest names its place set as the top-level filter"));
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

pub fn guard(wire: &proto::Guard) -> Result<rtdb_typed::submit::Guard, Status> {
    use proto::guard::Guard;

    if !wire.answer_recipe.is_empty() && !matches!(&wire.guard, Some(Guard::Answer(_))) {
        return Err(invalid("a replay recipe accompanies an answer guard"));
    }
    match &wire.guard {
        Some(Guard::Unchanged(unchanged)) => Ok(rtdb_typed::submit::Guard::Unchanged {
            predicate: predicate(unchanged.predicate.as_ref())?,
            since: unchanged.since,
        }),
        Some(Guard::Absent(selection)) => Ok(rtdb_typed::submit::Guard::Absent { predicate: predicate(Some(selection))? }),
        Some(Guard::Witnessed(sealed)) => Ok(rtdb_typed::submit::Guard::Witnessed { sealed: sealed.to_vec() }),
        Some(Guard::Answer(sealed)) => Ok(rtdb_typed::submit::Guard::Answer {
            sealed: sealed.to_vec(), recipe: wire.answer_recipe.to_vec(),
        }),
        None => Err(invalid("missing adapter guard")),
    }
}

#[cfg(test)]
mod round_trip;

mod submit_refusal;
pub use submit_refusal::{recorded_refusal_class, submit_cut_to_wire, submit_refusal_to_wire};

pub fn instant_edit(wire: &proto::InstantSeriesEdit) -> Result<rtdb_typed::instant::Edit, Status> {
    use proto::instant_series_edit::Op as Wire;
    use rtdb_typed::instant::{Edit, Op, Sample};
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
    let edit = Edit {
        table: table(wire.table.as_ref())?, place: wire.place.to_vec(), series_id: wire.series_id.to_vec(), op,
        key_payload: wire.key_payload.to_vec(), label: wire.label.to_vec(),
    };
    if !edit.valid() { return Err(invalid("invalid instant series edit")); }
    Ok(edit)
}

pub fn instant_edit_to_wire(edit: &rtdb_typed::instant::Edit) -> proto::InstantSeriesEdit {
    use proto::instant_series_edit::{Op as Wire, Sample};
    use rtdb_typed::instant::Op;
    proto::InstantSeriesEdit {
        table: Some(table_to_wire(&edit.table)), place: edit.place.clone().into(), series_id: edit.series_id.clone().into(),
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
