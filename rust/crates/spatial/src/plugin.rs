use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::derived::{BuiltDerived, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};
use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern};
use rtdb_plan::{AccessClaim, BinaryOp, ClaimContext, ClaimProvider, ClaimShape, Expr, ScalarId};
use rtdb_query::{Decline, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, value::Value};
use tokio_util::sync::CancellationToken;

pub const SPATIAL_KIND: KindId = KindId::literal("spatial");
pub const SPATIAL_FORMAT: FormatGeneration = FormatGeneration::new(4).unwrap();
pub const TAGGED_WKB_V1: &str = "tagged-wkb-v1";

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: SPATIAL_KIND,
    format: SPATIAL_FORMAT,
    owner: OwnerPolicy::Trie,
};

/// Passive registry of named geometry encodings; `tagged-wkb-v1` is built in and application encodings register via Pass A.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeometryEncodings {
    names: BTreeSet<String>,
}

impl Default for GeometryEncodings {
    fn default() -> Self {
        Self { names: BTreeSet::from([TAGGED_WKB_V1.to_owned()]) }
    }
}

impl GeometryEncodings {
    pub fn contains(&self, name: &str) -> bool { self.names.contains(name) }

    pub fn register(&mut self, name: impl Into<String>) -> Result<()> {
        let name = name.into();
        if name.is_empty() || name.len() > 128 {
            return Err(Anomaly::incorrect("rtdb.spatial/invalid-encoding", "Geometry encoding name is invalid"));
        }
        self.names.insert(name);
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialSpec {
    pub encoding: String,
}

impl SpatialSpec {
    pub fn encode(&self) -> Vec<u8> {
        let bytes = self.encoding.as_bytes();
        let mut out = Vec::with_capacity(2 + bytes.len());
        out.push(1);
        out.push(bytes.len() as u8);
        out.extend_from_slice(bytes);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 2 || bytes[0] != 1 {
            return Err(Anomaly::incorrect("rtdb.spatial/invalid-spec", "Malformed spatial index specification"));
        }
        let len = usize::from(bytes[1]);
        if bytes.len() != 2 + len {
            return Err(Anomaly::incorrect("rtdb.spatial/invalid-spec", "Truncated spatial encoding specification"));
        }
        let encoding = std::str::from_utf8(&bytes[2..])
            .map_err(|_| Anomaly::incorrect("rtdb.spatial/invalid-spec", "Spatial encoding is not UTF-8"))?
            .to_owned();
        Ok(Self { encoding })
    }
}

pub struct SpatialSpecCodec {
    encodings: GeometryEncodings,
}

impl Default for SpatialSpecCodec {
    fn default() -> Self { Self { encodings: GeometryEncodings::default() } }
}

impl SpatialSpecCodec {
    pub fn new(encodings: GeometryEncodings) -> Self { Self { encodings } }
}

impl IndexSpec for SpatialSpecCodec {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        _partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if columns.len() != 1 {
            return Err(Anomaly::incorrect("rtdb.spatial/invalid-columns", "A spatial index requires one geometry column"));
        }
        let mut encoding = TAGGED_WKB_V1.to_owned();
        for (key, value) in options {
            match key.as_str() {
                "encoding" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::incorrect("rtdb.spatial/invalid-option", "Spatial encoding option must be a string"));
                    };
                    if !self.encodings.contains(name) {
                        return Err(Anomaly::incorrect("rtdb.spatial/unknown-encoding", format!("Unknown geometry encoding: {name}")));
                    }
                    encoding = name.clone();
                }
                unknown => {
                    return Err(Anomaly::incorrect("rtdb.spatial/unknown-option", format!("Unknown spatial index option: {unknown}")));
                }
            }
        }
        Ok(SpatialSpec { encoding }.encode())
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        let decoded = SpatialSpec::decode(spec)?;
        Ok(BTreeMap::from([("encoding".into(), decoded.encoding)]))
    }
}

pub struct SpatialClaimProvider;

impl ClaimProvider for SpatialClaimProvider {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        for declaration in context.declarations {
            if declaration.kind != SPATIAL_KIND || declaration.table != context.table.name.table {
                continue;
            }
            let Some(column) = declaration.columns.first() else { continue; };
            if context.predicates.iter().any(|predicate| matches_spatial_predicate(predicate, column, context)) {
                claims.push(AccessClaim {
                    kind: SPATIAL_KIND,
                    declaration_name: declaration.name.clone(),
                    declaration_generation: declaration.generation,
                    shape: ClaimShape::Narrow,
                    cost: 25,
                    payload: Vec::new(),
                });
            }
        }
        claims
    }
}

fn matches_spatial_predicate(expr: &Expr, column: &str, context: &ClaimContext<'_>) -> bool {
    match expr {
        Expr::Binary { op: BinaryOp::And, left, right } => {
            matches_spatial_predicate(left, column, context) || matches_spatial_predicate(right, column, context)
        }
        Expr::Call { dispatch, args, .. } if dispatch.scalar_id() == ScalarId::SpatialMatch => {
            matches!(args.first(), Some(Expr::Column { id, .. }) if context.column_name(*id) == Some(column))
        }
        _ => false,
    }
}

pub struct SpatialReader;

#[async_trait]
impl IndexReader for SpatialReader {
    fn kind(&self) -> KindId { SPATIAL_KIND }

    async fn read(
        &self,
        _claim: &AccessClaim,
        declaration: &IndexDeclaration,
        _partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let _spec = SpatialSpec::decode(&declaration.spec)?;
        Ok(ReadOutcome::Decline(Decline::NotCovered))
    }
}

pub struct SpatialDerivedBuilder;

#[async_trait]
impl DerivedBuilder for SpatialDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &CancellationToken,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::incorrect("rtdb.spatial/missing-declaration", "Spatial builder requires an index declaration")
        })?;
        let spec = SpatialSpec::decode(&declaration.spec)?;
        if cancellation.is_cancelled() {
            return Err(Anomaly::interrupted("rtdb.spatial/cancelled", "Spatial build cancelled"));
        }
        let mut payload = Vec::new();
        payload.extend_from_slice(b"RTDBSPT4");
        payload.extend_from_slice(&spec.encode());
        payload.extend_from_slice(&(owner.pages.len() as u32).to_be_bytes());
        let object = stager.stage_bytes(&payload)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: Vec::new() })
    }
}

pub fn spatial_plugin() -> SideIndexPlugin {
    spatial_plugin_with_encodings(GeometryEncodings::default())
}

pub fn spatial_plugin_with_encodings(encodings: GeometryEncodings) -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(SpatialSpecCodec::new(encodings)),
        claims: Arc::new(SpatialClaimProvider),
        reader: Arc::new(SpatialReader),
        builder: Arc::new(SpatialDerivedBuilder),
    }
}

/// Returns the row-local spatial scalar definitions registered into [`rtdb_lang::FunctionCatalog`]
/// at host assembly (Pass K §2, K-14).
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::spatial::defs()
        .into_iter()
        .filter(|def| {
            matches!(
                def.id,
                rtdb_lang::ScalarId::SpatialMatch | rtdb_lang::ScalarId::SpatialDistance
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spatial_spec_codec_accepts_tagged_wkb_and_rejects_unknown_encoding() {
        let codec = SpatialSpecCodec::default();
        let table = TableRef::new("public", "places");
        let bytes = codec.validate(&table, "places_geo", &["geom".into()], &[], &BTreeMap::new()).unwrap();
        assert_eq!(codec.render(&bytes).unwrap().get("encoding").map(String::as_str), Some(TAGGED_WKB_V1));
        let bad = BTreeMap::from([("encoding".into(), Value::Utf8("unknown-encoding".into()))]);
        assert!(codec.validate(&table, "places_geo", &["geom".into()], &[], &bad).is_err());
    }
}
