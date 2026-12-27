use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SideIndexStage {
    pub declaration: rtdb_schema_vocab::index_declaration::IndexDeclaration,
    pub lease: rtdb_index::lifecycle::StageLease,
}

impl SideIndexStage {
    pub fn new(declaration: rtdb_schema_vocab::index_declaration::IndexDeclaration, owner: Vec<u8>, expires_at_micros: i64) -> Self {
        Self { declaration, lease: rtdb_index::lifecycle::StageLease { owner, expires_at_micros } }
    }
}
