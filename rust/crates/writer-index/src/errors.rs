use rtdb_value::error::{Code, public};

pub const STAGING_EXHAUSTED: Code = public::STAGING_EXHAUSTED.named("rtdb.writer/staging-exhausted");
