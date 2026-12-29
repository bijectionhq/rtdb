use rtdb_format_keys::derived::FormatGeneration;
use rtdb_schema_vocab::index_declaration::KindId;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindDescriptor {
    pub id: KindId,
    pub format: FormatGeneration,
}

pub(crate) const ENTITY_HISTORY: KindId = KindId::literal("entity-history");
