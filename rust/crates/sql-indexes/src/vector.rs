mod read;

pub use read::RouterRecords;
use read::VectorReader;

use crate::common::{claim, declarations, ordered_shape};

use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use rtdb_format::{
    SystemColumn,
    derived::{IndexDeclaration, IndexSpec, KindId},
    vector_index_spec::{Method, VECTOR_KIND, VectorSpec},
};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, Expr, ScalarId};
use rtdb_query_scan::side_index::SideIndexPlugin;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, numeric, value::Value};

pub struct VectorSpecCodec;

impl IndexSpec for VectorSpecCodec {
    fn kind(&self) -> KindId { VECTOR_KIND }

    fn validate(
        &self,
        _table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>> {
        IndexDeclaration::validate_name(name)?;
        if !matches!(columns, [column] if !column.is_empty() && !SystemColumn::is_reserved_name(column)) {
            return Err(Anomaly::from_code(crate::errors::vector::INVALID_COLUMNS, "A vector index requires exactly one stored vector column"));
        }
        VectorSpec::validate_partition_columns(partition_columns)?;
        let mut dimensions: Option<u32> = None;
        let mut method = Method::Ivf;
        let mut recall: f64 = 1.0;
        for (key, value) in options {
            match key.as_str() {
                "dimensions" => {
                    let dim = numeric::integer(value)
                        .and_then(|v| u32::try_from(v).ok())
                        .filter(|&v| (1..=4096).contains(&v))
                        .ok_or_else(|| Anomaly::from_code(crate::errors::vector::DEFINITION, "Vector dimensions must be between 1 and 4096"))?;
                    dimensions = Some(dim);
                }
                "method" => {
                    let Value::Utf8(name) = value else {
                        return Err(Anomaly::from_code(crate::errors::vector::DEFINITION, "Vector method option must be a string"));
                    };
                    method = Method::parse(name)?;
                }
                "recall" => {
                    let r = numeric::number(value)
                        .filter(|r| r.is_finite() && *r > 0.0 && *r <= 1.0)
                        .ok_or_else(|| Anomaly::from_code(crate::errors::vector::RECALL, "Recall must lie in (0, 1]"))?;
                    recall = r;
                }
                unknown => {
                    return Err(Anomaly::from_code(crate::errors::vector::UNKNOWN_OPTION, format!("Unknown vector index option: {unknown}")));
                }
            }
        }
        let dimensions = dimensions.ok_or_else(|| Anomaly::from_code(crate::errors::vector::DEFINITION, "Vector index requires dimensions"))?;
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
        for declaration in declarations(context, VECTOR_KIND) {
            if declaration.columns.first().map(String::as_str) != Some(col_name) {
                continue;
            }
            if VectorSpec::decode(&declaration.spec).is_err() {
                continue;
            }
            let limit = context.top_k.filter(|&k| (1..=128).contains(&k)).map_or(0, |k| k as u8);
            claims.push(claim(declaration, ordered_shape(first), 15, vec![limit]));
        }
        claims
    }
}

pub fn vector_plugin(routers: Arc<dyn RouterRecords>) -> SideIndexPlugin {
    SideIndexPlugin {
        spec: Arc::new(VectorSpecCodec),
        claims: Arc::new(VectorClaimProvider),
        reader: Arc::new(VectorReader(routers)),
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

    #[test]
    fn vector_ddl_refuses_reserved_columns_and_partition_columns() {
        let table = TableRef::new("public", "docs");
        let options = BTreeMap::from([("dimensions".into(), Value::I64(3))]);
        let validate = |column: &str, partitions: &[String]| {
            VectorSpecCodec.validate(&table, "embedding_idx", &[column.into()], partitions, &options)
        };

        assert!(validate("embedding", &[]).is_ok());
        assert_eq!(validate("_id", &[]).unwrap_err().code, crate::errors::vector::INVALID_COLUMNS);
        assert_eq!(validate("_valid_from", &[]).unwrap_err().code, crate::errors::vector::INVALID_COLUMNS);
        assert_eq!(
            validate("embedding", &["region".into()]).unwrap_err().code,
            rtdb_format::errors::INVALID_VECTOR_PARTITION,
        );
    }
}
