mod read;
#[path = "vector_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vector_step;

use read::VectorReader;

use crate::common::{claim, declarations, ordered_shape};

use std::{collections::BTreeMap, sync::Arc};

use rtdb_format_keys::vector_index_spec::{Method, VECTOR_KIND, VectorSpec};
use rtdb_schema_vocab::{SystemColumn, index_declaration::{IndexDeclaration, IndexSpec, KindId}};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, Expr, ScalarId, SortExpr};
use rtdb_plan::index_read::SideIndexPlugin;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::TableRef, numeric, value::Value}};

pub struct VectorSpecCodec;

/// The options that a definition has named so far.
struct Chosen {
    dimensions: Option<u32>,
    method: Method,
    recall: f64,
}

impl Chosen {
    fn choose(&mut self, option: &str, value: &Value) -> Result<()> {
        match option {
            "dimensions" => self.dimensions = Some(dimensions_of(value)?),
            "method" => self.method = method_of(value)?,
            "recall" => self.recall = recall_of(value)?,
            unknown => {
                return Err(Anomaly::from_code(crate::errors::vector::UNKNOWN_OPTION, format!("Unknown vector index option: {unknown}")));
            }
        }
        Ok(())
    }
}

fn definition(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::vector::DEFINITION, message)
}

fn dimensions_of(value: &Value) -> Result<u32> {
    numeric::integer(value)
        .and_then(|value| vector_step::dimension_count(value, rtdb_index::projection::MAX_DIMENSIONS))
        .ok_or_else(|| definition(format!("Vector dimensions must be between 1 and {}", rtdb_index::projection::MAX_DIMENSIONS)))
}

fn method_of(value: &Value) -> Result<Method> {
    let Value::Utf8(name) = value else {
        return Err(definition("Vector method option must be a string"));
    };
    Method::parse(name)
}

fn recall_of(value: &Value) -> Result<f64> {
    numeric::number(value)
        .filter(|recall| vector_step::recall_fits(recall.to_bits()))
        .ok_or_else(|| Anomaly::from_code(crate::errors::vector::RECALL, "Recall must lie in (0, 1]"))
}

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
        let first = columns.first().map_or("", String::as_str);
        if !vector_step::vector_column(columns.len(), first.is_empty(), SystemColumn::is_reserved_name(first)) {
            return Err(Anomaly::from_code(crate::errors::vector::INVALID_COLUMNS, "A vector index requires exactly one stored vector column"));
        }
        VectorSpec::validate_partition_columns(partition_columns)?;
        let mut chosen = Chosen { dimensions: None, method: Method::Ivf, recall: 1.0 };
        for (key, value) in options {
            chosen.choose(key, value)?;
        }
        let Chosen { dimensions, method, recall } = chosen;
        let dimensions = dimensions.ok_or_else(|| definition("Vector index requires dimensions"))?;
        VectorSpec { dimensions, method, recall }.encode()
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
        let Some((first, column)) = nearest_first(context) else { return Vec::new(); };
        let bound = vector_step::row_bound(context.top_k);
        declarations(context, VECTOR_KIND)
            .filter(|declaration| declaration.columns.first().map(String::as_str) == Some(column))
            .filter(|declaration| VectorSpec::decode(&declaration.spec).is_ok())
            .map(|declaration| claim(declaration, ordered_shape(first), 15, vec![bound]))
            .collect()
    }
}

/// The first order of the scan and the column that it measures, if the order reads the nearest rows to a fixed vector first.
fn nearest_first<'a>(context: &ClaimContext<'a>) -> Option<(&'a SortExpr, &'a str)> {
    let first = context.order_by?.first()?;
    let Expr::Call { dispatch, args, .. } = &first.expr else { return None; };
    if !vector_step::reads_nearest(first.descending, dispatch.scalar_id() == ScalarId::CosineDistance) {
        return None;
    }
    let [Expr::Column { id, .. }, probe] = args.as_slice() else { return None; };
    context.column_name(*id).filter(|_| is_fixed(probe)).map(|column| (first, column))
}

fn is_fixed(probe: &Expr) -> bool {
    vector_step::probe_is_fixed(matches!(probe, Expr::Literal(_)), matches!(probe, Expr::Parameter { .. }))
}

pub fn vector_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        spec: Arc::new(VectorSpecCodec),
        claims: Arc::new(VectorClaimProvider),
        reader: Arc::new(VectorReader),
    }
}

/// Returns the row-local vector similarity scalar definitions registered into [`rtdb_lang::FunctionCatalog`]
/// at host assembly (Pass K K-14r, K-31: single `cosine_distance` kernel; `approximate_nearest` has no row form).
pub fn scalar_defs() -> Vec<rtdb_lang::FunctionDef> {
    rtdb_lang::functions::search::defs()
        .into_iter()
        .filter(|def| vector_step::registers(def.id == ScalarId::CosineDistance, def.id == ScalarId::CosineDistanceF32))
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
            rtdb_format_keys::errors::INVALID_VECTOR_PARTITION,
        );
    }
}

#[test]
fn vector_dimensions_follow_the_projection_limit() {
    let maximum = rtdb_index::projection::MAX_DIMENSIONS;
    assert_eq!(vector_step::dimension_count(0, maximum), None);
    assert_eq!(vector_step::dimension_count(maximum.into(), maximum), Some(maximum.into()));
    assert_eq!(vector_step::dimension_count(i128::from(maximum) + 1, maximum), None);
}
