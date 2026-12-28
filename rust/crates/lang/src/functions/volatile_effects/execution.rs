use {rtdb_value::error::Result, rtdb_storage_encoding::value::Value};

use crate::context::EvalContext;

pub(super) fn eval_random(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let bits = crate::context::entropy(ctx)?.draw_u64().map_err(|_| rtdb_value::errors::entropy_failed())?;
    let (numerator, denominator) = crate::bits::random_fraction(bits);
    let unit = (numerator as f64) * (1.0 / denominator as f64);
    Ok(Value::F64(unit))
}

pub(super) fn eval_gen_random_uuid(_args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let mut bytes = [0u8; 16];
    crate::context::entropy(ctx)?.fill_bytes(&mut bytes).map_err(|_| rtdb_value::errors::entropy_failed())?;
    // RFC 4122 version 4 UUID variant 1.
    (bytes[6], bytes[8]) = crate::bits::uuid_v4_octets(bytes[6], bytes[8]);
    Ok(Value::Uuid(bytes))
}
