use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
};
use rtdb_format::{
    derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern},
    vector_index_spec::{Method, VECTOR_KIND, VectorSpec},
};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, Expr, ScalarId};
use rtdb_query_scan::side_index::SideIndexPlugin;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, numeric, value::Value};

use crate::{ivf, read::{RouterRecords, VectorReader}};

pub const VECTOR_FORMAT: FormatGeneration = FormatGeneration::new(ivf::FORMAT_VERSION).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: VECTOR_KIND,
    format: VECTOR_FORMAT,
    owner: OwnerPolicy::Trie,
};

pub struct VectorSpecCodec;

impl IndexSpec for VectorSpecCodec {
    fn kind(&self) -> KindId { VECTOR_KIND }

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
            return Err(Anomaly::from_code(crate::errors::INVALID_COLUMNS, "A vector index requires exactly one vector column"));
        }
        let mut dimensions: Option<u32> = None;
        let mut method = Method::Ivf;
        let mut recall: f64 = 1.0;
        for (key, value) in options {
            match key.as_str() {
                "dimensions" => {
                    let dim = numeric::integer(value)
                        .and_then(|v| u32::try_from(v).ok())
                        .filter(|&v| (1..=4096).contains(&v))
                        .ok_or_else(|| Anomaly::from_code(crate::errors::DEFINITION, "Vector dimensions must be between 1 and 4096"))?;
                    dimensions = Some(dim);
                }
                "method" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::from_code(crate::errors::METHOD, "Vector method option must be a string"));
                    };
                    method = Method::parse(name)?;
                }
                "recall" => {
                    let r = numeric::number(value)
                        .filter(|r| r.is_finite() && *r > 0.0 && *r <= 1.0)
                        .ok_or_else(|| Anomaly::from_code(crate::errors::RECALL, "Recall must lie in (0, 1]"))?;
                    recall = r;
                }
                unknown => {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_OPTION, format!("Unknown vector index option: {unknown}")));
                }
            }
        }
        let dimensions = dimensions.ok_or_else(|| Anomaly::from_code(crate::errors::DEFINITION, "Vector index requires dimensions"))?;
        Ok(VectorSpec { dimensions, method, recall }.encode())
    }

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
        let decoded = VectorSpec::decode(spec)?;
        Ok(BTreeMap::from([
            ("dimensions".into(), decoded.dimensions.to_string()),
            ("method".into(), decoded.method.name().into()),
            ("recall".into(), decoded.recall.to_string()),
        ]))
    }
}

pub struct VectorClaimProvider;

impl ClaimProvider for VectorClaimProvider {
    fn kind(&self) -> KindId { VECTOR_KIND }

    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
        let mut claims = Vec::new();
        let Some([first, ..]) = context.order_by else { return claims; };
        if first.descending {
            return claims;
        }
        let Expr::Call { dispatch, args, .. } = &first.expr else { return claims; };
        if dispatch.scalar_id() != ScalarId::CosineDistance {
            return claims;
        }
        let [Expr::Column { id, .. }, probe] = args.as_slice() else { return claims; };
        let Some(col_name) = context.column_name(*id) else { return claims; };
        if !matches!(probe, Expr::Literal(_) | Expr::Parameter { .. }) {
            return claims;
        }
        for declaration in context.declarations {
            if declaration.kind != VECTOR_KIND || declaration.table != context.table.name.table {
                continue;
            }
            if declaration.columns.first().map(String::as_str) != Some(col_name) {
                continue;
            }
            if VectorSpec::decode(&declaration.spec).is_err() {
                continue;
            }
            claims.push(AccessClaim {
                kind: VECTOR_KIND,
                declaration_name: declaration.name.clone(),
                declaration_generation: declaration.generation,
                shape: ClaimShape::Ordered {
                    order_key: first.expr.clone(),
                    descending: first.descending,
                    nulls_first: first.nulls_first,
                },
                cost: 15,
                payload: vec![context.top_k.filter(|&k| (1..=128).contains(&k)).map_or(0, |k| k as u8)],
            });
        }
        claims
    }
}

pub struct VectorDerivedBuilder;

#[async_trait]
impl DerivedBuilder for VectorDerivedBuilder {
    fn descriptor(&self) -> KindDescriptor { DESCRIPTOR }

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived> {
        let declaration = declaration.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MISSING_DECLARATION, "Vector builder requires an index declaration")
        })?;
        let spec = VectorSpec::decode(&declaration.spec)?;
        let column = declaration.columns.first().ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_COLUMNS, "A vector index requires exactly one vector column")
        })?;
        let (bytes, receipt) = ivf::build(
            &declaration.table,
            column,
            &declaration.spec,
            spec.dimensions as usize,
            &owner.pages,
            &owner.memory,
            cancellation,
        )
        .await?;
        let object = stager.stage_bytes(&bytes)?;
        Ok(BuiltDerived { object, read: ReadPattern::Ranged, receipt: receipt.encode() })
    }
}

pub fn vector_plugin(routers: Arc<dyn RouterRecords>) -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(VectorSpecCodec),
        claims: Arc::new(VectorClaimProvider),
        reader: Arc::new(VectorReader(routers)),
        builder: Arc::new(VectorDerivedBuilder),
    }
}

/// Returns the row-local vector similarity scalar definitions registered into [`rtdb_lang::FunctionCatalog`]
/// at host assembly (Pass K K-14r, K-31: single `cosine_distance` kernel; `approximate_nearest` has no row form).
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::search::defs()
        .into_iter()
        .filter(|def| {
            matches!(
                def.id,
                rtdb_lang::ScalarId::CosineDistance | rtdb_lang::ScalarId::CosineDistanceF32
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_spec_codec_validates_and_renders_options() {
        let codec = VectorSpecCodec;
        let table = TableRef::new("public", "items");
        let options = BTreeMap::from([
            ("dimensions".into(), Value::I64(128)),
            ("method".into(), Value::Utf8("ivf".into())),
            ("recall".into(), Value::F64(0.95)),
        ]);
        let bytes = codec.validate(&table, "items_emb", &["embedding".into()], &[], &options).unwrap();
        let rendered = codec.render(&bytes).unwrap();
        assert_eq!(rendered.get("dimensions").map(String::as_str), Some("128"));
        assert_eq!(rendered.get("method").map(String::as_str), Some("ivf"));
        assert_eq!(rendered.get("recall").map(String::as_str), Some("0.95"));
    }
}
