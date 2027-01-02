//! Single definition of the RTDB query language (Pass I §3.2–§3.4).
//!
//! `rtdb-lang` sits below `rtdb-plan` and owns:
//! - One [`FunctionCatalog`] shared read-only by SQL and XTQL.
//! - Closed callable identities (`ScalarId`, `AggregateId`, `WindowId`, `TableFnId`) and host
//!   extension handles (`ExtensionFnId`).
//! - One module per callable family in [`functions`], with `Body::{Compute, Effect}` separating
//!   synchronous kernels from suspending effect overloads (`sleep`, `pg_sleep`, `pg_sleep_for`).
//! - Single type-promotion, temporal-unification, and comparison/equality rules in [`types`].
//! - Single [`CastPlan`] service in [`cast`].
//! - Single [`AggregateDef`] in [`aggregate`].
//! - With `eval`, executable kernels and generic lifts over charged columns.
//! - With `eval`, the evaluation context and statement instant.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod aggregate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_absence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod aggregate_inputs;
#[cfg(feature = "eval")]
mod arrow_kernel;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arithmetic_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bits;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod calendar_fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod call_id;
pub mod cast;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cast_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cast_table;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod comparison_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod integer_result;
#[cfg(feature = "eval")]
mod interval_cast;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval_field;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval_fields;
pub mod catalog;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod catalog_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod common_type;
#[cfg(feature = "eval")]
pub mod context;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod date_shift;
#[cfg(feature = "eval")]
mod decimal;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_bytes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decimal_digits;
#[cfg(feature = "eval")]
mod declared_integers;
#[cfg(feature = "eval")]
pub mod env;
pub mod functions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod junction;
#[cfg(feature = "eval")]
mod operand;
pub mod kernel;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kernel_step;
#[cfg(feature = "eval")]
pub mod lift;
#[cfg(feature = "eval")]
pub mod like;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod like_runs;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod like_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_row;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operator_type;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overload_choice;
pub mod pg_catalog;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod places;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod privilege_words;
#[cfg(feature = "eval")]
pub mod regex;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod regex_step;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod regex_work;
#[cfg(feature = "eval")]
mod row_codes;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_failure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_id;
pub mod series;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_args_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_members;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod string_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod temporal_step;
#[cfg(feature = "eval")]
pub mod text_kernel;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod told;
pub mod types;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod types_step;
#[cfg(feature = "eval")]
pub mod value_ops;
#[cfg(feature = "eval")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value_ops_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod volatility;
pub mod errors;

pub use aggregate::AggregateDef;
pub use cast::CastPlan;
pub use catalog::{
    AggregateId, Body, BuiltinEffect, ComputeDispatch, ComputeHandle, ComputeOverload,
    EffectDispatch, EffectHandle, EffectId, EffectOverload, EffectSignature,
    ExtensionFnId, FunctionCatalog, FunctionCatalogBuilder, FunctionDef, Nameable, OverloadIndex,
    Params, Resolved, ResultRule, ScalarId, Selected, TableFnDef, TableFnId, TypePattern,
    WindowDef, WindowId,
};
#[cfg(feature = "eval")]
pub use declared_integers::{has_short_integer, with_declared_integers};
#[cfg(feature = "eval")]
pub use context::{
    Cancellation, CatalogNamePort, EmptyCatalogNames, EvalContext, NeverCancelled, SchemaName,
    StatementInstant, };
#[cfg(feature = "eval")]
pub use env::{Asker, DeclaredLocale, ServerIdentity, SessionEnv};
pub use functions::search::analyzer_index;
#[cfg(feature = "eval")]
pub use functions::string::str_values;
pub use functions::temporal::{
    clock_unit, normalize_timezone, range_bin_element_type, truncation_zone,
};
#[cfg(feature = "eval")]
pub use kernel::{ColumnFn, Kernel, Operand, RowFn, TypedFn};
#[cfg(feature = "eval")]
pub use row_codes::{is_of_a_row, of_a_row};
#[cfg(feature = "eval")]
pub use pg_catalog::{CatalogNamesAdapter, PgCatalogLookup};
pub use pg_catalog::format_relation_name;
pub use types_step::MAX_SQL_DECIMAL_PRECISION;
pub use types::{
    CastTarget, CastTimezone, DeferredInterval, DeferredPrecision, IntervalField, IntervalFieldInput, IntervalQualifier,
    MALFORMED_XTQL_CAST, SqlInteger, boolean_type,
    default_decimal_type, fractional_precision, is_float_scalar, is_integer_scalar, is_null_only, is_signed_integer,
    names_object, is_numeric_scalar, is_temporal_scalar, least_upper_bound, promote_scalar, arithmetic_scalar,
    unify_temporal, validate_comparison_types, validate_equality_types, validate_predicate_comparison_types, validate_sort_key_types,
};
#[cfg(feature = "eval")]
pub use value_ops::{
    arrow_text, cast, cast_bound_float_list, cast_bound_timestamp, cast_sql,
    cast_date_timestamp_ticks, cast_target, decimal_term, decimal_to_f64, decimal_total, is_true,
    query_clock_instant, same_group_in_timezone,
    sql_eq, sql_eq_in_timezone, timestamp_micros,
};
pub use volatility::Volatility;

#[cfg(all(test, feature = "eval"))]
mod tests {
    use super::*;
    use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
    use rtdb_effects::{Effects, deterministic::{DeterministicEffects, FaultPlan, Seed}};
    use rtdb_storage_encoding::{
        instant_text::Instant,
        logical::{LogicalType, ScalarType},
        ordered::OrderedSet,
        value::Value,
        zone::ZoneId,
    };

    fn test_ctx<'a>(
        effects: &'a Effects,
        budget: &'a std::sync::Arc<MemoryBudget>,
        allocation: &'a AllocationScope,
        search_path: &'a [String],
    ) -> EvalContext<'a> {
        EvalContext {
            text_scores: None,
            snapshot_token: None,
            timezone: ZoneId::utc(),
            statement_instant: StatementInstant::pinned(Instant::new(1_700_000_000, 0).unwrap()),
            entropy: Some(effects.entropy().as_ref()),
            budget,
            allocation,
            cancellation: &NeverCancelled,
            names: &EmptyCatalogNames,
            principal: Some("test"),
            database: "rtdb",
            search_path,
            server_version: "rtdb-test",
        }
    }

    #[test]
    fn interval_storage_and_cast_agree_on_months_and_subsecond_precision() {
        use IntervalField::{Minute, Second, Year};
        use rtdb_storage_encoding::logical::TimeUnit;
        let det = DeterministicEffects::new(Seed(42), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let duration = Value::Duration { value: -1_999, unit: TimeUnit::Nanosecond };
        for (start, end, precision, input, expected) in [
            (Year, None, 9, Value::I64(2), Value::IntervalYearMonth(24)),
            (Second, None, 9, Value::I64(2), Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 2_000_000_000 }),
            (Second, None, 6, duration.clone(), Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: -1_000 }),
            (Second, None, 9, duration, Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: -1_999 }),
            (Second, None, 9, Value::Utf8("2".into()), Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 2_000_000_000 }),
            (Minute, Some(Second), 9, Value::Utf8("0:0.000000001".into()), Value::IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 1 }),
        ] {
            let qualifier = IntervalQualifier { start, end, leading_precision: Some(2), fractional_precision: Some(precision) };
            assert_eq!(qualifier.result_type(&input.logical_type()), expected.logical_type());
            assert_eq!(interval_cast::cast(&input, &qualifier, &ctx), Ok(expected));
        }
    }

    #[test]
    fn builtins_catalog_builds_without_name_clashes_and_resolves_all_kinds() {
        let catalog = FunctionCatalog::builtins();
        assert_eq!(catalog.resolve("abs"), Some(Resolved::Scalar(ScalarId::Abs)));
        assert_eq!(catalog.resolve("mod"), Some(Resolved::Scalar(ScalarId::Mod)));
        assert_eq!(catalog.resolve("ceiling"), Some(Resolved::Scalar(ScalarId::Ceil)));
        assert_eq!(catalog.resolve("every"), Some(Resolved::Aggregate(AggregateId::BoolAnd)));
        assert_eq!(catalog.resolve("stddev"), Some(Resolved::Aggregate(AggregateId::StddevSamp)));
        assert_eq!(catalog.resolve("row_number"), Some(Resolved::Window(WindowId::RowNumber)));
        assert_eq!(catalog.resolve("range"), Some(Resolved::Table(TableFnId::Range)));
        assert_eq!(catalog.resolve("generate_series"), Some(Resolved::Table(TableFnId::GenerateSeries)));
        assert_eq!(catalog.resolve("sleep"), Some(Resolved::Scalar(ScalarId::Sleep)));
        assert_eq!(catalog.resolve("pg_sleep"), Some(Resolved::Scalar(ScalarId::Sleep)));
        assert_eq!(catalog.resolve("pg_sleep_for"), Some(Resolved::Scalar(ScalarId::Sleep)));
    }

    #[test]
    fn duplicate_extension_name_is_rejected_at_assembly() {
        let err = FunctionCatalogBuilder::with_builtins()
            .add_scalar(FunctionDef {
                id: ScalarId::Extension(ExtensionFnId(1)),
                names: Nameable::named("abs"),
                body: Body::Compute(vec![]),
            })
            .build()
            .err()
            .expect("duplicate name must fail assembly");
        assert_eq!(err.code.name, "rtdb.lang/catalog-name-clash");
    }

    #[test]
    fn sleep_selects_effect_dispatch_and_never_compute() {
        let catalog = FunctionCatalog::builtins();
        let selected = catalog
            .select_scalar(ScalarId::Sleep, &[LogicalType::Scalar(ScalarType::F64)])
            .unwrap();
        match selected {
            Selected::Effect { dispatch: EffectDispatch::Single(handle), result_type } => {
                assert_eq!(handle.effect, EffectId::Builtin(BuiltinEffect::Sleep));
                assert_eq!(result_type, LogicalType::Null);
            }
            other => panic!("expected Effect dispatch, got {other:?}"),
        }
    }

    #[test]
    fn union_argument_selects_per_leg_compute_dispatch() {
        let catalog = FunctionCatalog::builtins();
        let union_ty = LogicalType::Union(OrderedSet::from([
            LogicalType::Scalar(ScalarType::I64),
            LogicalType::Scalar(ScalarType::F64),
        ]));
        let selected = catalog
            .select_scalar(ScalarId::Add, &[union_ty, LogicalType::Scalar(ScalarType::I64)])
            .unwrap();
        match selected {
            Selected::Compute { dispatch: ComputeDispatch::PerLeg(legs), .. } => {
                assert_eq!(legs.len(), 2);
            }
            other => panic!("expected PerLeg compute dispatch, got {other:?}"),
        }
    }

    /// (Unrun.)
    #[test]
    fn a_row_whose_type_was_not_planned_takes_the_overload_of_its_own_type() {
        let catalog = FunctionCatalog::builtins();
        let union = |types: [ScalarType; 2]| [LogicalType::from_legs(types.map(LogicalType::Scalar))];
        let argument = union([ScalarType::Utf8, ScalarType::FixedSizeBinary(4)]);
        let Selected::Compute { dispatch: ComputeDispatch::PerLeg(legs), .. } = catalog.select_scalar(ScalarId::OctetLength, &argument).unwrap()
        else {
            panic!("a union has a leg for each type");
        };
        let overload = |value: Value| catalog.compute_leg(&legs, &[value]).map(|handle| handle.overload.0);
        assert_eq!(overload(Value::Utf8("ab".into())).unwrap(), 0);
        assert_eq!(overload(Value::FixedSizeBinary(vec![1; 4])).unwrap(), 1);
        assert_eq!(overload(Value::FixedSizeBinary(vec![1; 2])).unwrap(), 1);
        assert_eq!(overload(Value::Bool(true)).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);

        let argument = union([ScalarType::F64, ScalarType::Duration(rtdb_storage_encoding::logical::TimeUnit::Second)]);
        let Selected::Effect { dispatch: EffectDispatch::PerLeg(legs), .. } = catalog.select_scalar(ScalarId::Sleep, &argument).unwrap()
        else {
            panic!("a union has a leg for each type");
        };
        assert_eq!(catalog.effect_leg(&legs, &[Value::F32(0.0)]).unwrap().overload.0, 0);
        assert_eq!(catalog.effect_leg(&legs, &[Value::Bool(true)]).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);
    }

    #[test]
    fn random_and_gen_random_uuid_are_volatile_and_read_entropy() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(42), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
            catalog.select_scalar(ScalarId::Random, &[]).unwrap()
        else {
            panic!("random must be compute");
        };
        assert_eq!(handle.volatility, Volatility::Volatile);
        let ov = catalog.compute_overload(handle).unwrap();
        let v1 = ov.kernel.eval_row(&[], &result_type, &ctx).unwrap();
        let v2 = ov.kernel.eval_row(&[], &result_type, &ctx).unwrap();
        assert_ne!(v1, v2);
        for value in [v1, v2] {
            assert!(matches!(value, Value::F64(draw) if (0.0..1.0).contains(&draw)));
        }
    }

    /// (Unrun.)
    #[test]
    fn a_text_that_may_draw_names_a_volatile_function() {
        let catalog = FunctionCatalog::shared_builtins();
        for text in [
            "INSERT INTO docs (_id) VALUES (gen_random_uuid())", "DELETE FROM docs WHERE RaNdOm() < 0.5",
            "UPDATE docs SET v = pg_catalog.\"random\"()", "INSERT INTO docs XTQL ($$(rel [{:_id 1}] [_id])$$)",
        ] {
            assert!(catalog.may_draw(text), "{text}");
        }
        for text in ["", "INSERT INTO docs (_id) VALUES (1)", "DELETE FROM docs WHERE v < CURRENT_TIMESTAMP"] {
            assert!(!catalog.may_draw(text), "{text}");
        }
    }

    #[test]
    fn drawing_names_match_at_byte_boundaries_in_the_filtered_catalog() {
        let catalog = FunctionCatalog::shared_builtins();
        let uuid_only = catalog.filtered(|id| id == Resolved::Scalar(ScalarId::GenRandomUuid));
        let none = catalog.filtered(|_| false);
        for text in ["RaNdOm", "rRaNdOm", "é雪RANDOM", "xXéql", "xtq", "rando", "gGen_RanDom_UuiD", "αxTqL", ""] {
            let contains = |name: &str| text.as_bytes().windows(name.len()).any(|part| part.eq_ignore_ascii_case(name.as_bytes()));
            assert_eq!(none.may_draw(text), contains("xtql"), "{text}");
            let uuid_or_xtql = contains("gen_random_uuid") || contains("xtql");
            assert_eq!(uuid_only.may_draw(text), uuid_or_xtql, "{text}");
            assert_eq!(catalog.may_draw(text), uuid_or_xtql || contains("random"), "{text}");
        }
    }

    /// (Unrun.)
    #[test]
    fn the_sign_of_a_half_float_leaves_it_a_half_float() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let half = LogicalType::Scalar(ScalarType::F16);
        for (id, bits, expected) in [
            (ScalarId::Abs, 0xbe00, 0x3e00), (ScalarId::Abs, 0x8000, 0x0000), (ScalarId::Abs, 0xfc00, 0x7c00),
            (ScalarId::Negate, 0x3e00, 0xbe00), (ScalarId::Negate, 0x0000, 0x8000),
        ] {
            let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
                catalog.select_scalar(id, std::slice::from_ref(&half)).unwrap()
            else { panic!("a sign must be compute") };
            let kernel = catalog.compute_overload(handle).unwrap().kernel;
            assert_eq!(result_type, half);
            assert_eq!(kernel.eval_row(&[Value::F16(bits)], &result_type, &ctx).unwrap(), Value::F16(expected), "{id:?} {bits:x}");
        }
    }

    #[test]
    fn boolean_coercion_truth_tests_and_not_distinguish_absence_from_other_values() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        for (value, absent, held, coerced) in [
            (Value::Null, true, None, false),
            (Value::Undefined, true, None, false),
            (Value::Bool(false), false, Some(false), false),
            (Value::Bool(true), false, Some(true), true),
            (Value::I64(0), false, None, true),
            (Value::Utf8("".into()), false, None, true),
        ] {
            let eval = |id| {
                let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
                    catalog.select_scalar(id, &[value.logical_type()]).unwrap()
                else { panic!("expected a scalar predicate") };
                let kernel = catalog.compute_overload(handle).unwrap().kernel;
                kernel.eval_row(std::slice::from_ref(&value), &result_type, &ctx)
            };
            assert_eq!(eval(ScalarId::Boolean), Ok(Value::Bool(coerced)));
            assert_eq!(eval(ScalarId::BooleanPred), Ok(Value::Bool(held.is_some())));
            assert_eq!(eval(ScalarId::IsNull), Ok(Value::Bool(absent)));
            assert_eq!(eval(ScalarId::IsTrue), Ok(Value::Bool(held == Some(true))));
            assert_eq!(eval(ScalarId::IsFalse), Ok(Value::Bool(held == Some(false))));
            match held {
                Some(b) => assert_eq!(eval(ScalarId::Not), Ok(Value::Bool(!b))),
                None if absent => assert_eq!(eval(ScalarId::Not), Ok(Value::Null)),
                None => assert_eq!(eval(ScalarId::Not).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH),
            }
        }
    }

    #[test]
    fn equality_checks_nested_sets_even_in_nullable_and_encoded_unions() {
        use rtdb_storage_encoding::logical::{ListKind, LogicalType as L, RunEndWidth, ScalarType as S};
        let int = L::Scalar(S::I64);
        let scalar = L::Union([int.clone(), L::Null, L::Scalar(S::Utf8)].into());
        let encoded = scalar.clone().run_end_encoded(RunEndWidth::I16).unwrap();
        assert_eq!(validate_equality_types(&encoded, &int.clone().maybe()), Ok(()));

        let set = L::List { kind: ListKind::Set, element: Box::new(int) };
        let mixed = L::Union([scalar, L::list(set.clone()).maybe()].into());
        let encoded = mixed.run_end_encoded(RunEndWidth::I32).unwrap();
        let other = L::list(set).maybe();
        for (left, right) in [(&encoded, &other), (&other, &encoded)] {
            assert_eq!(validate_equality_types(left, right).unwrap_err().code, crate::errors::SET_EQUALITY);
        }
    }

    #[test]
    fn quantified_equality_checks_array_shape_before_null_and_stops_at_a_match() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let eval = |needle: Value, array: Value| {
            let types = [needle.logical_type(), array.logical_type()];
            let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
                catalog.select_scalar(ScalarId::IdEqAny, &types).unwrap()
            else { panic!("expected quantified equality") };
            let kernel = catalog.compute_overload(handle).unwrap().kernel;
            kernel.eval_row(&[needle, array], &result_type, &ctx)
        };
        assert_eq!(eval(Value::Null, Value::I64(0)).unwrap_err().code, crate::errors::FUNCTION_TYPE_MISMATCH);
        assert_eq!(eval(Value::Null, Value::Null), Ok(Value::Null));
        assert_eq!(eval(Value::Null, Value::list(vec![])), Ok(Value::Bool(false)));
        assert_eq!(eval(Value::Null, Value::list(vec![Value::I64(1)])), Ok(Value::Null));
        for (items, expected) in [
            (vec![Value::I64(1)], Value::Bool(false)),
            (vec![Value::Null, Value::I64(1)], Value::Null),
            (vec![Value::Null, Value::I64(2), Value::Null], Value::Bool(true)),
        ] {
            let fixed = Value::FixedSizeList(items.clone().into());
            assert_eq!(eval(Value::I64(2), fixed).unwrap(), expected);
            assert_eq!(eval(Value::I64(2), Value::list(items)).unwrap(), expected);
        }
    }

    #[test]
    fn the_logarithms_have_the_same_bits_on_every_platform() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        for (id, argument, bits) in [
            (ScalarId::Ln, 3.0, 0x3ff1_93ea_7aad_030a_u64), (ScalarId::Ln, 14.0, 0x4005_1cca_16d7_bba8),
            (ScalarId::Log10, 2404.0, 0x400b_0c27_5e2f_65bc), (ScalarId::Log10, 1000.0, 3.0_f64.to_bits()),
        ] {
            let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
                catalog.select_scalar(id, &[LogicalType::Scalar(ScalarType::F64)]).unwrap()
            else {
                panic!("{id:?} must be compute");
            };
            let answer = catalog.compute_overload(handle).unwrap()
                .kernel.eval_row(&[Value::F64(argument)], &result_type, &ctx).unwrap();
            assert!(matches!(answer, Value::F64(value) if value.to_bits() == bits), "{id:?}({argument}) = {answer:?}");
        }
    }

    /// Every overload of the catalogue, beside a NULL at each place: the value is of the type that the overload declares for
    /// those arguments. A function that refuses the arguments has nothing to compare.
    #[test]
    fn a_function_beside_null_has_the_type_that_it_declares() {
        fn sample(pattern: &TypePattern) -> Option<Value> {
            Some(match pattern {
                TypePattern::Any | TypePattern::Text => Value::Utf8("timezone".into()),
                TypePattern::Bool => Value::Bool(true),
                TypePattern::Int | TypePattern::SignedInt | TypePattern::Numeric => Value::I32(1),
                TypePattern::Date | TypePattern::Temporal => Value::DateDay(1),
                TypePattern::Timestamp | TypePattern::ZonedTimestamp => Value::instant(1, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"),
                TypePattern::List => Value::list(vec![Value::I32(1)]),
                TypePattern::Binary => Value::Binary(vec![1]),
                _ => return None,
            })
        }
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let mut compared = 0;
        for def in catalog.scalar_defs() {
            let Body::Compute(overloads) = &def.body else { continue; };
            for overload in overloads {
                let patterns = match &overload.params {
                    Params::Fixed(patterns) => patterns.clone(),
                    Params::Variadic { min, pattern } => vec![pattern.clone(); (*min).max(2)],
                    Params::Optional { max, pattern, .. } => vec![pattern.clone(); *max],
                };
                for null_at in 0..patterns.len() {
                    let args: Option<Vec<_>> = patterns.iter().enumerate()
                        .map(|(at, pattern)| if at == null_at { Some(Value::Null) } else { sample(pattern) }).collect();
                    let Some(args) = args else { continue; };
                    let types: Vec<_> = args.iter().map(Value::logical_type).collect();
                    let Ok(declared) = overload.result.derive(&types) else { continue; };
                    let Ok(value) = overload.kernel.eval_row(&args, &declared, &ctx) else { continue; };
                    let actual = value.logical_type();
                    assert_eq!(declared.join(&actual), declared, "{:?}({types:?}) gives {value:?}", def.id);
                    compared += 1;
                }
            }
        }
        assert!(compared > 100, "{compared}");
    }

    #[test]
    fn elementwise_kernel_lifts_to_charged_column() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } =
            catalog
                .select_scalar(
                    ScalarId::Add,
                    &[LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::I64)],
                )
                .unwrap()
        else {
            panic!("add must be compute");
        };
        let ov = catalog.compute_overload(handle).unwrap();
        let a = Value::I64(10);
        let b = Value::I64(32);
        let col = ov
            .kernel
            .eval_column(&[Operand::Constant(&a), Operand::Constant(&b)], 3, &result_type, &ctx)
            .unwrap();
        assert_eq!(col.len(), 3);
    }
}
