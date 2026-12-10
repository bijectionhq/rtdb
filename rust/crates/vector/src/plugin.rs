use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    cow_tree::ResidencyPageReader,
    derived::{BuiltDerived, CancelCheck, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
};
use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId, ReadPattern};
use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, Expr, ParameterIndex, ScalarId};
use rtdb_query_scan::side_index::{Decline, IndexAnswer, IndexReader, PartitionReadContext, ReadOutcome, SideIndexPlugin};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, numeric, order::Direction, time::EventOp, value::Value};

use crate::ivf::{self, Cell, Emission, VectorReceipt};

pub const VECTOR_KIND: KindId = KindId::literal("vector");
pub const VECTOR_FORMAT: FormatGeneration = FormatGeneration::new(ivf::FORMAT_VERSION).unwrap();

pub const DESCRIPTOR: KindDescriptor = KindDescriptor {
    id: VECTOR_KIND,
    format: VECTOR_FORMAT,
    owner: OwnerPolicy::Trie,
};

#[derive(Clone, Debug, PartialEq)]
pub struct VectorSpec {
    pub dimensions: u32,
    pub method: crate::Method,
    pub recall: f64,
}

impl VectorSpec {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(14);
        out.push(1);
        out.push(match self.method { crate::Method::Ivf => 1 });
        out.extend_from_slice(&self.dimensions.to_be_bytes());
        out.extend_from_slice(&self.recall.to_bits().to_be_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 14 || bytes[0] != 1 {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed vector index specification"));
        }
        let method = match bytes[1] {
            1 => crate::Method::Ivf,
            _ => return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Unknown vector index method tag")),
        };
        let dimensions = u32::from_be_bytes(bytes[2..6].try_into().unwrap());
        let recall = f64::from_bits(u64::from_be_bytes(bytes[6..14].try_into().unwrap()));
        if dimensions == 0 || !(recall.is_finite() && recall > 0.0 && recall <= 1.0) {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Invalid vector dimensions or recall"));
        }
        Ok(Self { dimensions, method, recall })
    }
}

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
        let mut method = crate::Method::Ivf;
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
                    method = crate::Method::parse(name)?;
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
                payload: vec![u8::from(context.top_k)],
            });
        }
        claims
    }
}

pub struct VectorReader;

fn declined(decline: Decline) -> Result<ReadOutcome> {
    Ok(ReadOutcome::Decline(decline))
}

fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::CANCELLED, "Vector index read cancelled")
}

#[async_trait]
impl IndexReader for VectorReader {
    fn kind(&self) -> KindId { VECTOR_KIND }

    /// Streams the partition in ascending `cosine_distance(column, probe)` order, each bound the row's exact key.
    /// Declines whenever the exact route would answer differently: a probe the kernel refuses or turns every
    /// distance null, an owner holding a refused vector, an uncovered owner, or a live row the kernel refuses.
    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome> {
        let spec = VectorSpec::decode(&declaration.spec)?;
        let dimensions = spec.dimensions as usize;
        let recall = match claim.payload.as_slice() {
            [0] => 1.0,
            [1] => spec.recall,
            _ => return declined(Decline::NotCovered),
        };
        let ClaimShape::Ordered { order_key, descending: false, nulls_first } = &claim.shape else {
            return declined(Decline::NotCovered);
        };
        let Expr::Call { args, .. } = order_key else { return declined(Decline::NotCovered) };
        let probe = match args.as_slice() {
            [_, Expr::Literal(value)] => value,
            [_, Expr::Parameter { index, .. }] => partition.parameters.get(ParameterIndex(*index))?,
            _ => return declined(Decline::NotCovered),
        };
        let Cell::Vector(probe) = ivf::classify(probe, dimensions) else { return declined(Decline::NotCovered) };
        let Some(column) = declaration.columns.first() else { return declined(Decline::NotCovered) };
        if partition.snapshot().trie_catalog().fork_capped() {
            return declined(Decline::NotCovered);
        }
        let Some(table_entry) = partition.snapshot().table_catalog().entry(&declaration.table) else {
            return declined(Decline::NotCovered);
        };
        let expected_digest = ivf::spec_digest(&declaration.table, column, &declaration.spec);

        let tries = partition.snapshot().trie_catalog().current_tries(&declaration.table);
        let mut owners = Vec::with_capacity(tries.len());
        for trie in tries {
            let resolved_view = trie.owner_view();
            let Some(record) = trie.artefacts.iter().find(|record| {
                record.kind() == VECTOR_KIND.as_str()
                    && record.typed_format_generation() == Some(VECTOR_FORMAT)
                    && record.definition_version() == declaration.generation as i64
                    && record.typed_owner_view() == resolved_view
            }) else {
                return declined(Decline::NotCovered);
            };
            let object = trie.artefact_key(&table_entry.slug, record)?;
            let receipt = match VectorReceipt::decode(record.stats()) {
                Ok(receipt) if receipt.spec_digest == expected_digest && receipt.dimensions == spec.dimensions => receipt,
                _ => return declined(Decline::corrupt(&object)),
            };
            if receipt.refused > 0 {
                return declined(Decline::NotCovered);
            }
            owners.push((object, receipt));
        }

        let mut clusters = Vec::new();
        let mut nulls = BTreeSet::new();
        let mut reservations = Vec::new();
        let mut null_charge = partition.memory.reserve(0)?;
        let null_charge_mut = Arc::get_mut(&mut null_charge).expect("the reader owns the null reservation");
        let row_bytes = dimensions * size_of::<f64>() + 128;
        for (object, receipt) in owners {
            if partition.cancellation.is_cancelled() {
                return Err(cancelled());
            }
            let Some(root) = &receipt.root else { continue };
            let pages = ResidencyPageReader::new(Arc::clone(partition.storage), object.clone());
            let probe = ivf::Probe { components: &probe, recall, bounds: partition.bounds, cancellation: partition.cancellation };
            let loaded = match ivf::load(&pages, root, dimensions, Some(probe), partition.memory).await {
                Ok(loaded) => loaded,
                Err(error) => return declined(Decline::of_read_error(&object, error)?),
            };
            for version in loaded.nulls {
                if !nulls.contains(&version.iid)
                    && null_charge_mut.grow_to(null_charge_mut.bytes().saturating_add(64)).is_err()
                {
                    return declined(Decline::OverBudget);
                }
                nulls.insert(version.iid);
            }
            reservations.push(loaded.reservation);
            clusters.extend(loaded.clusters.into_iter().filter(|cluster| !cluster.members.is_empty()));
        }

        // Cover live segments in the captured snapshot.
        let mut computed = Vec::new();
        let mut live = partition.memory.reserve(0)?;
        let live_charge = Arc::get_mut(&mut live).expect("the reader owns the live reservation");
        for segment in partition.snapshot().iter_segments(&declaration.table) {
            for (batch, start) in segment.batches_from(0) {
                for offset in start..batch.len() {
                    if offset % 128 == 0 && partition.cancellation.is_cancelled() {
                        return Err(cancelled());
                    }
                    let event = batch.view().borrow_event(offset)?;
                    let header = event.header();
                    if header.op != EventOp::Put
                        || header.valid_time.lower().0 >= partition.bounds.valid_time.upper().0
                        || header.valid_time.upper().0 <= partition.bounds.valid_time.lower().0
                        || header.system_from.0 >= partition.bounds.system_time.upper().0
                    {
                        continue;
                    }
                    match ivf::event_cell(&event, column, dimensions)? {
                        Cell::Null => {
                            if !nulls.contains(&header.iid)
                                && null_charge_mut.grow_to(null_charge_mut.bytes().saturating_add(64)).is_err()
                            {
                                return declined(Decline::OverBudget);
                            }
                            nulls.insert(header.iid);
                        }
                        Cell::Refused => return declined(Decline::NotCovered),
                        Cell::Vector(components) => {
                            if live_charge.grow_to(live_charge.bytes().saturating_add(row_bytes)).is_err() {
                                return declined(Decline::OverBudget);
                            }
                            computed.push((header.iid, components));
                        }
                    }
                }
            }
        }
        reservations.extend([live, null_charge]);

        let emission =
            Emission::new(probe, Direction::new(false, *nulls_first), clusters, computed, nulls, reservations)?;
        Ok(ReadOutcome::Answer(IndexAnswer::Ordered(Box::pin(futures::stream::iter(emission)))))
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

pub fn vector_plugin() -> SideIndexPlugin {
    SideIndexPlugin {
        descriptor: DESCRIPTOR,
        spec: Arc::new(VectorSpecCodec),
        claims: Arc::new(VectorClaimProvider),
        reader: Arc::new(VectorReader),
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
