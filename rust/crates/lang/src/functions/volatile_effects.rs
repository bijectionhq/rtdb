//! Volatile compute callables (`random`, `gen_random_uuid`) and suspending effect callables
//! (`sleep`, `pg_sleep`, `pg_sleep_for`) (Pass I §3.2, M12a, I06-29, I06-30).
//!
//! `sleep` / `pg_sleep` / `pg_sleep_for` have `Body::Effect` with NO synchronous kernel; binders
//! hoist them to plan `Effect` nodes awaited by operators through pass G's effect port.

use rtdb_value::{
    error::Result,
    logical::{LogicalType, ScalarType},
    value::Value,
};

use crate::catalog::{
    Body, BuiltinEffect, ComputeOverload, EffectId, EffectOverload, EffectSignature, FunctionDef,
    Nameable, Params, ResultRule, ScalarId, TypePattern,
};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn eval_random(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let bits = crate::context::entropy(ctx)?.draw_u64().map_err(|_| rtdb_value::errors::entropy_failed())?;
    let (numerator, denominator) = crate::bits::random_fraction(bits);
    let unit = (numerator as f64) * (1.0 / denominator as f64);
    Ok(Value::F64(unit))
}

fn eval_gen_random_uuid(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut bytes = [0u8; 16];
    crate::context::entropy(ctx)?.fill_bytes(&mut bytes).map_err(|_| rtdb_value::errors::entropy_failed())?;
    // RFC 4122 version 4 UUID variant 1.
    (bytes[6], bytes[8]) = crate::bits::uuid_v4_octets(bytes[6], bytes[8]);
    Ok(Value::Uuid(bytes))
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Random,
            names: Nameable::named("random"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(eval_random),
                volatility: Volatility::Volatile,
            }]),
        },
        FunctionDef {
            id: ScalarId::GenRandomUuid,
            names: Nameable::named("gen_random_uuid"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([]),
                result: ResultRule::Fixed(LogicalType::Scalar(ScalarType::Uuid)),
                kernel: Kernel::Elementwise(eval_gen_random_uuid),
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
