use std::collections::BTreeSet;

use chrono_tz::Tz;
use rtdb_source_state::{Charset, DecodeEnvironment, ReaderSchema};
use rtdb_value::error::{Anomaly, Result};

/// Validated, immutable decode context built from a binding's folded [`DecodeEnvironment`]
/// (Pass F §3.2, M12, M13, M14, M15). Holds no I/O handle and no clock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeContext {
    tz: Tz,
    charset: Charset,
    reader_schema: ReaderSchema,
    text_types: BTreeSet<String>,
}

impl DecodeContext {
    pub fn from_environment(env: &DecodeEnvironment) -> Result<Self> {
        env.validate()?;
        let tz: Tz = env.timezone.parse().map_err(|_| {
            Anomaly::incorrect(
                "rtdb/source-misconfigured",
                format!("Timezone {:?} is not in RTDB's pinned tzdb", env.timezone),
            )
        })?;
        Ok(Self {
            tz,
            charset: env.charset,
            reader_schema: env.reader_schema.clone(),
            text_types: env.text_types.clone(),
        })
    }

    pub const fn tz(&self) -> Tz {
        self.tz
    }

    pub const fn charset(&self) -> Charset {
        self.charset
    }

    pub fn reader_schema(&self) -> &ReaderSchema {
        &self.reader_schema
    }

    /// Whether the schema-qualified Postgres type `schema.name` is opted into text admission (M15).
    pub fn is_text_type(&self, schema: &str, name: &str) -> bool {
        let qualified = format!("{schema}.{name}");
        self.text_types.contains(&qualified)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_validates_pinned_tzdb_and_matches_schema_qualified_text_types() {
        let mut env = DecodeEnvironment::default();
        env.text_types.insert("public.citext".into());
        let ctx = DecodeContext::from_environment(&env).unwrap();
        assert_eq!(ctx.tz(), chrono_tz::UTC);
        assert!(ctx.is_text_type("public", "citext"));
        assert!(!ctx.is_text_type("other", "citext"));

        let mut bad = DecodeEnvironment::default();
        bad.timezone = "Mars/Olympus_Mons".into();
        assert_eq!(
            DecodeContext::from_environment(&bad).unwrap_err().code,
            "rtdb/source-misconfigured"
        );
    }
}
