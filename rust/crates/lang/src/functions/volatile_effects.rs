//! Volatile compute callables (`random`, `gen_random_uuid`) and suspending effect callables
//! (`sleep`, `pg_sleep`, `pg_sleep_for`) (Pass I §3.2, M12a, I06-29, I06-30).
//!
//! `sleep` / `pg_sleep` / `pg_sleep_for` have `Body::Effect` with NO synchronous kernel; binders
//! hoist them to plan `Effect` nodes awaited by operators through pass G's effect port.

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
use execution::{eval_random, eval_gen_random_uuid};
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use crate::catalog::{Body, BuiltinEffect, ComputeOverload, EffectId, EffectOverload, EffectSignature, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Random,
            names: Nameable::named("random"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(callback!(eval_random)),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::GenRandomUuid,
            names: Nameable::named("gen_random_uuid"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Uuid)),
                kernel: Kernel::Elementwise(callback!(eval_gen_random_uuid)),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::Sleep,
            names: Nameable::with_aliases("sleep", &["pg_sleep", "pg_sleep_for"]),
            body: Body::Effect(vec![
                EffectOverload {
                    signature: EffectSignature {
                        id: EffectId::Builtin(BuiltinEffect::Sleep),
                        params: Params::fixed([TypePattern::Numeric]),
                        result: ResultRule::Fixed(LogicalType::Null),
                    },
                },
                EffectOverload {
                    signature: EffectSignature {
                        id: EffectId::Builtin(BuiltinEffect::Sleep),
                        params: Params::fixed([TypePattern::Duration]),
                        result: ResultRule::Fixed(LogicalType::Null),
                    },
                },
                EffectOverload {
                    signature: EffectSignature {
                        id: EffectId::Builtin(BuiltinEffect::Sleep),
                        params: Params::fixed([TypePattern::Interval]),
                        result: ResultRule::Fixed(LogicalType::Null),
                    },
                },
            ]),
        },
    ]
}
