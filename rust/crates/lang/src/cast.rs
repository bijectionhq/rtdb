//! Single RTDB cast service (`CastPlan`, Pass I §3.4, M12, M18, M19).
//!
//! Decides cast legality, conversion, result type, and [`Volatility`] per `(from, to)` at bind
//! time, and applies over single values and columns under the single non-optional `EvalContext`.
//! - Zone-free targets are `Volatility::Immutable` and eligible for bind-time folding.
//! - Session-zone temporal targets and `regclass`/`regproc` casts are `Volatility::Stable`, never
//!   folded at bind, and resolve `regclass`/`regproc` at run time through `ctx.names`.

use {rtdb_storage_encoding::{coercion::Width, logical::{ListKind, LogicalType, ScalarType}}, rtdb_value::error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};
use crate::cast_step;
use crate::cast_table::{Cast, Kind, cast_of, is_total_for_rows, qualified_interval_of};
use crate::types::CastTarget;
use crate::volatility::Volatility;

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub(crate) use execution::{
    cast_to_text, date_timestamp_ticks, in_common_type, local_timestamp_ticks, shortest_decimal,
    sql_infinity_text, text_form, text_timestamp_ticks, timestamp_ticks,
};

/// Planned cast decision produced at bind time and executed at run time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CastPlan {
    pub source: LogicalType,
    pub target: CastTarget,
    pub result_type: LogicalType,
    pub volatility: Volatility,
}

impl CastPlan {
    /// Validates legality of casting `source` to `target` and computes its [`Volatility`] and
    /// exact result [`LogicalType`].
    pub fn plan(source: &LogicalType, target: &CastTarget) -> Result<Self> {
        target.validate_source(source)?;
        let volatile = source_volatility(source, target)?.combine(target_volatility(target));
        let result_type = target.result_type(source);
        Ok(Self {
            source: source.clone(),
            target: target.clone(),
            result_type,
            volatility: volatile,
        })
    }

    fn check_list_exists(source: &LogicalType, element: &CastTarget) -> Result<()> {
        check_present_legs(source, |leg| match leg {
            LogicalType::List { kind: ListKind::List, element: from } => Self::check_exists(&from, element),
            _ => Ok(()),
        })
    }

    fn check_scalar_cast_exists(source: &LogicalType, to: Kind, target: &CastTarget) -> Result<()> {
        check_present_legs(source, |leg| match &leg {
            LogicalType::Scalar(from) if cast_to_target(kind_of(from), to, target) != Cast::Missing => Ok(()),
            _ => Err(leg),
        }).map_err(|leg| cast_err(format!("Unsupported cast: {leg:?} -> {:?}", target.logical_type())))
    }

    /// Refuses a cast that exists for no value of `source` but NULL. It reads the table that `Self::apply_value` reads, so
    /// what it refuses would fail for every such value. A list is refused by the type of its elements, as in PostgreSQL, so also
    /// one that is empty or holds NULL alone. A source of an unknown type refuses nothing.
    pub fn check_exists(source: &LogicalType, target: &CastTarget) -> Result<()> {
        match target {
            CastTarget::WithTemporalPrecision { target, .. } | CastTarget::SqlTemporal { target, .. } => Self::check_exists(source, target),
            CastTarget::List(element) => Self::check_list_exists(source, element),
            _ => kind_of_target(target).map_or(Ok(()), |to| Self::check_scalar_cast_exists(source, to, target)),
        }
    }

    /// Constructs a [`CastPlan`] without rejecting unknown/deferred parameter source legs.
    pub fn deferred(source: &LogicalType, target: &CastTarget) -> Self {
        let volatile = source.legs().into_iter()
            .filter_map(|leg| leg_cast_volatility(&leg, target).ok())
            .fold(target_volatility(target), Volatility::combine);
        Self {
            source: source.clone(),
            target: target.clone(),
            result_type: target.result_type(source),
            volatility: volatile,
        }
    }

    pub fn volatility(&self) -> Volatility {
        self.volatility
    }

    /// Whether the cast looks a name up, on the search path of the session. An element of a list counts too.
    pub fn reads_names(&self) -> bool { self.target.names_object() }

    /// Whether a transaction must guard the catalog for this conversion. A stable cast to a
    /// date, time or timestamp can read the session zone, as can formatting a timestamp.
    /// A cast to text with any other source may need to format a table or function name.
    pub fn requires_catalog_claim(&self) -> bool {
        match self.volatility {
            Volatility::Immutable => false,
            Volatility::Stable => match required_type(&self.result_type) {
                LogicalType::Scalar(ScalarType::Utf8) => !matches!(required_type(&self.source),
                    LogicalType::Scalar(ScalarType::Timestamp { .. })),
                LogicalType::Scalar(ty) => !crate::types::is_temporal_scalar(ty) && !matches!(ty, ScalarType::Time { .. }),
                _ => true,
            },
            Volatility::Volatile => true,
        }
    }

    pub fn result_type(&self) -> &LogicalType {
        &self.result_type
    }

    /// Whether the cast has a value for every row of an expression of the planned type `source`. False where that is not
    /// known, and for an integer cast to less than BIGINT: a row can hold a longer integer than its plan says.
    pub fn is_total_for(&self, source: &LogicalType) -> bool {
        source.all_legs_match(|leg| match leg {
            LogicalType::Null => true,
            LogicalType::Scalar(from) => kind_of_target(&self.target).is_some_and(|to| is_total_for_rows(kind_of(from), to)),
            _ => false,
        })
    }

}

fn integer_width(scalar: &ScalarType) -> Option<Width> {
    use ScalarType as S;
    Some(match scalar {
        S::I8 | S::U8 => Width::W8,
        S::I16 | S::U16 => Width::W16,
        S::I32 | S::U32 => Width::W32,
        S::I64 | S::U64 => Width::W64,
        _ => return None,
    })
}

fn kind_of_numeric(scalar: &ScalarType) -> Option<Kind> {
    use ScalarType as S;
    Some(match scalar {
        S::F16 => Kind::HalfFloat,
        S::F32 | S::F64 => Kind::Float,
        S::Decimal { .. } => Kind::Decimal,
        other => return integer_width(other).map(|width| {
            crate::cast_table::integer_kind(width, matches!(other, S::I8 | S::I16 | S::I32 | S::I64))
        }),
    })
}

fn kind_of_id_or_object(scalar: &ScalarType) -> Kind {
    match scalar {
        ScalarType::Utf8 => Kind::Text,
        ScalarType::Keyword => Kind::Keyword,
        ScalarType::Uuid => Kind::Uuid,
        ScalarType::Uri => Kind::Uri,
        _ => Kind::Object,
    }
}

fn kind_of_non_numeric(scalar: &ScalarType) -> Kind {
    use ScalarType as S;
    if let Some(span) = span_of_scalar(scalar) { return span; }
    match scalar {
        S::DateDay | S::DateMilli => Kind::Date,
        S::Timestamp { .. } => Kind::Timestamp,
        S::Time { .. } => Kind::Time,
        other => kind_of_id_or_object(other),
    }
}

fn span_of_scalar(scalar: &ScalarType) -> Option<Kind> {
    crate::cast_table::span_kind(
        matches!(scalar, ScalarType::Duration(_)),
        matches!(scalar, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro),
    )
}

/// The kind of a scalar type in the table of casts.
fn kind_of(scalar: &ScalarType) -> Kind {
    if let Some(number) = kind_of_numeric(scalar) { return number; }
    match scalar {
        ScalarType::Bool => Kind::Bool,
        ScalarType::Binary => Kind::Binary,
        ScalarType::FixedSizeBinary(_) => Kind::FixedBinary,
        other => kind_of_non_numeric(other),
    }
}

fn kind_of_temporal_target(target: &CastTarget) -> Option<Kind> {
    Some(match target {
        CastTarget::Timestamp { .. } => Kind::Timestamp,
        CastTarget::Time { .. } => Kind::Time,
        _ => return crate::cast_table::span_kind(
            matches!(target, CastTarget::Duration { .. }),
            matches!(target, CastTarget::IntervalDefault | CastTarget::Interval(_) | CastTarget::DeferredInterval(_)),
        ),
    })
}

/// The kind that a target gives. A target with an interval qualifier, a list and a target that wraps another one judge
/// their sources themselves.
fn kind_of_target(target: &CastTarget) -> Option<Kind> {
    Some(match target {
        CastTarget::Logical(LogicalType::Scalar(scalar)) => kind_of(scalar),
        CastTarget::RegClass | CastTarget::RegProc | CastTarget::Oid => Kind::Object,
        CastTarget::DecimalDefault | CastTarget::Decimal { .. } => Kind::Decimal,
        other => return kind_of_sql_target(other).or_else(|| kind_of_temporal_target(other)),
    })
}

fn kind_of_sql_target(target: &CastTarget) -> Option<Kind> {
    Some(match target {
        CastTarget::SqlInteger(integer) => kind_of(&integer.scalar_type()),
        CastTarget::SqlReal => Kind::Float,
        CastTarget::SqlText => Kind::Text,
        _ => return None,
    })
}

/// The cast of a value of the kind `from` to `target`, whose kind is `to`.
fn cast_to_target(from: Kind, to: Kind, target: &CastTarget) -> Cast {
    match target {
        CastTarget::Interval(_) | CastTarget::DeferredInterval(_) => qualified_interval_of(from),
        _ => cast_of(from, to),
    }
}

fn present_legs(source: &LogicalType) -> impl Iterator<Item = LogicalType> {
    source.legs().into_iter().filter(|leg| !matches!(leg, LogicalType::Null))
}

/// An empty set of present legs imposes no restriction. Otherwise keep the last refusal until a leg succeeds.
fn check_present_legs<E>(
    source: &LogicalType, check: impl Fn(LogicalType) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    let mut result = Ok(());
    for leg in present_legs(source) {
        result = check(leg);
        if result.is_ok() { break; }
    }
    result
}

fn target_volatility(target: &CastTarget) -> Volatility {
    if cast_step::cast_plan_forces_stable(
        matches!(target, CastTarget::RegClass | CastTarget::RegProc),
        target.reads_session_zone(),
    ) {
        Volatility::Stable
    } else {
        Volatility::Immutable
    }
}

fn source_volatility(source: &LogicalType, target: &CastTarget) -> Result<Volatility> {
    present_legs(source).try_fold(Volatility::Immutable, |vol, leg| {
        leg_cast_volatility(&leg, target).map(|next| vol.combine(next))
    })
}

fn list_leg_volatility(leg: &LogicalType, inner: &CastTarget) -> Result<Volatility> {
    let inner_src = match leg {
        LogicalType::List { element, .. } => element.as_ref(),
        LogicalType::Scalar(ScalarType::Utf8) => &LogicalType::Scalar(ScalarType::Utf8),
        _ => return Ok(Volatility::Immutable),
    };
    source_volatility(inner_src, inner)
}

fn session_dependent_pair(leg: &LogicalType, target_ty: &LogicalType, same: bool) -> bool {
    let is_reg_to_utf8 = matches!((leg, target_ty), (LogicalType::Scalar(ScalarType::RegClass | ScalarType::RegProc), LogicalType::Scalar(ScalarType::Utf8)));
    let is_local_to_ts = matches!((leg, target_ty), (LogicalType::Scalar(ScalarType::Utf8 | ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Time { .. } | ScalarType::Timestamp { timezone: None, .. }), LogicalType::Scalar(ScalarType::Timestamp { .. })));
    let is_zoned_to_local_or_text = matches!((leg, target_ty), (LogicalType::Scalar(ScalarType::Timestamp { timezone: Some(_), .. }), LogicalType::Scalar(ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Timestamp { timezone: None, .. } | ScalarType::Time { .. } | ScalarType::Utf8)));
    cast_step::leg_volatility_is_stable(same, is_reg_to_utf8, is_local_to_ts, is_zoned_to_local_or_text)
}

fn pair_cast_volatility(leg: &LogicalType, target_ty: &LogicalType) -> Result<Volatility> {
    let same = leg == target_ty;
    let stable = session_dependent_pair(leg, target_ty, same);
    let compatible = matches!((leg, target_ty),
        (_, LogicalType::Scalar(ScalarType::Utf8))
        | (LogicalType::Scalar(_), LogicalType::Scalar(_))
        | (LogicalType::List { .. }, LogicalType::List { .. })
    );
    match cast_step::pair_access(same, stable, compatible) {
        cast_step::PairAccess::Session => Ok(Volatility::Stable),
        cast_step::PairAccess::Direct => Ok(Volatility::Immutable),
        cast_step::PairAccess::Refuse => Err(cast_err(format!("Cannot cast {leg:?} to {target_ty:?}"))),
    }
}

fn leg_cast_volatility(leg: &LogicalType, target: &CastTarget) -> Result<Volatility> {
    if let CastTarget::WithTemporalPrecision { target, .. } = target { return leg_cast_volatility(leg, target); }
    if target_volatility(target) == Volatility::Stable {
        return Ok(Volatility::Stable);
    }
    if let CastTarget::List(inner) = target { return list_leg_volatility(leg, inner); }
    let declared = target.logical_type();
    pair_cast_volatility(leg, required_type(&declared))
}

fn required_type(mut target_ty: &LogicalType) -> &LogicalType {
    while let LogicalType::Maybe(inner) = target_ty { target_ty = inner; }
    target_ty
}

fn cast_err(msg: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::CAST_ERROR, msg)
}
