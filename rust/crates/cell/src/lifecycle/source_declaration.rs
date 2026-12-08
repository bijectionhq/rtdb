//! The external source a lifecycle request binds a database to.

use rtdb_source_state::{CredentialRef, DecodeEnvironment, MapperSpec, RefusalPolicy, SourceKindId};
use serde::{Deserialize, Serialize};

/// An external source as the lifecycle API declares it: its closed kind, its secret-free settings,
/// its credential's key-home name, decode environment, mapper spec, and refusal policy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDeclaration {
    pub kind: SourceKindId,
    pub settings: Vec<u8>,
    pub credential: CredentialRef,
    #[serde(default)]
    pub decode_env: DecodeEnvironment,
    #[serde(default = "default_source_mapper")]
    pub mapper: MapperSpec,
    #[serde(default)]
    pub refusal_policy: RefusalPolicy,
}

fn default_source_mapper() -> MapperSpec {
    MapperSpec::mirror(Vec::new())
}
