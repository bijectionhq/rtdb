#[path = "fragment_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fragment_step;

use crate::invalid;
use std::{io::Write, sync::Arc};

use futures::future::BoxFuture;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::BoxBatchCursor;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_ipc::fragment::FragmentBytes;
use rtdb_format::{ encode_batch, iid_bounds::paths_of_length, metadata::iid_path::path_range};
use rtdb_plan::{Scan, TemporalFilter, names_object};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{format_tag, id::Iid, position::TransactionKey};
use {rtdb_value::{error::{Anomaly, Result}, time::{Interval, TemporalBounds}}, rtdb_storage_encoding::id::TableRef};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// The request a coordinator sends to the node that owns a fragment.
const FRAGMENT: &[u8] = format_tag::named(b"rtdb/scan-fragment/v1\0");

/// The deepest split: 4^4 = 256 fragments.
const MAXIMUM_DEPTH: u8 = 4;

/// A run of base-four trie buckets from the root, naming the IIDs that share it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
pub struct TriePrefix(Vec<u8>);

impl TriePrefix {
    pub fn new(buckets: Vec<u8>) -> Result<Self> {
        if !fragment_step::prefix_fits(buckets.len(), MAXIMUM_DEPTH)
            || !buckets.iter().copied().all(fragment_step::valid_bucket) {
            return Err(invalid(crate::errors::TRIE_PREFIX, format!("A fragment prefix is at most {MAXIMUM_DEPTH} buckets of 0 to 3")));
        }
        Ok(Self(buckets))
    }
    pub fn buckets(&self) -> &[u8] { &self.0 }
    /// The lowest and highest IIDs under the prefix.
    pub fn range(&self) -> Result<(Iid, Iid)> { path_range(&self.0) }
}

impl TryFrom<Vec<u8>> for TriePrefix {
    type Error = Anomaly;
    fn try_from(buckets: Vec<u8>) -> Result<Self> { Self::new(buckets) }
}
impl From<TriePrefix> for Vec<u8> { fn from(prefix: TriePrefix) -> Self { prefix.0 } }

impl std::fmt::Display for TriePrefix {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for bucket in &self.0 { write!(formatter, "{bucket}")?; }
        Ok(())
    }
}

/// How finely a scan splits: into every prefix of this many buckets, which together cover each IID exactly once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FragmentDepth(u8);

impl FragmentDepth {
    pub fn new(depth: u8) -> Result<Self> {
        if !fragment_step::split_depth(depth, MAXIMUM_DEPTH) { return Err(invalid(crate::errors::FRAGMENT_DEPTH, format!("A scan splits by 1 to {MAXIMUM_DEPTH} trie buckets"))); }
        Ok(Self(depth))
    }
    pub fn prefixes(self) -> Vec<TriePrefix> {
        paths_of_length(self.0).into_iter().map(TriePrefix).collect()
    }
}

/// The placed database the captured view reads: every node attached to it reads the same files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FragmentOrigin {
    pub database: [u8; 16],
}

/// One slice of a scan, as a node other than the coordinator evaluates it: the table's rows under `prefix`, resolved within
/// `bounds` over the snapshot whose latest transaction is `basis`, projected to the scan's columns and filtered only when every conjunct evaluates alike on any node.
/// It carries no index claim: a claim is planned and read by one node, and its bytes are not a wire format.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScanFragment {
    pub scan: Scan,
    pub prefix: TriePrefix,
    pub basis: TransactionKey,
    pub origin: Option<FragmentOrigin>,
    pub bounds: TemporalBounds,
    /// The coordinator's time zone, under which the predicates' casts read.
    pub timezone: String,
}

/// Whether `predicate` evaluates alike on any node: it names no parameter or outer row, calls nothing that reads the
/// clock, the session or chance, and holds no table or function. Such a value is found by its name on the session's path, and
/// its text is the name that the whole catalog gives it, of which the other node knows one table. A cast may read the time zone,
/// because the fragment carries it.
fn portable(predicate: &rtdb_plan::Expr) -> bool {
    let mut portable = true;
    // A value comes from a constant, a column, a call or a cast, so no other expression has to be asked for its type.
    predicate.visit(&mut |expr| {
        portable = fragment_step::keep_predicate(portable, portable_node(expr));
    });
    portable
}

fn portable_node(expr: &rtdb_plan::Expr) -> bool {
    use rtdb_plan::Expr;
    if let Expr::Call { dispatch, return_type, .. } = expr {
        return fragment_step::call_can_travel(dispatch.volatility() == rtdb_plan::Volatility::Immutable, names_object(return_type));
    }
    let bound_here = matches!(expr, Expr::Parameter { .. } | Expr::Correlated { .. });
    fragment_step::portable_value(bound_here, requires_catalog(expr))
}

fn requires_catalog(expr: &rtdb_plan::Expr) -> bool {
    use rtdb_plan::Expr;
    if let Expr::Cast { plan, .. } = expr { return plan.reads_names(); }
    if let Expr::Literal(value) = expr { return names_object(&value.logical_type()); }
    if let Expr::Column { data_type, .. } | Expr::Field { data_type, .. } = expr { return names_object(data_type); }
    copied_names(expr)
}

fn copied_names(expr: &rtdb_plan::Expr) -> bool {
    let rtdb_plan::Expr::RowCopy(fields) = expr else { return false; };
    fields.iter().any(|field| names_object(&field.data_type))
}

impl ScanFragment {
    pub fn database(&self) -> &str { &self.scan.table.name.database }
    pub fn table(&self) -> &TableRef { &self.scan.table.name.table }

    /// Keep a mixed conjunction intact at the coordinator. Moving a later comparison ahead
    /// of a parameter, volatile call or fallible guard changes which rows reach that guard.
    #[allow(clippy::expect_used, reason = "The bounds end above `upper`, so `upper` did not saturate and lies one above the cut, and the lower bound is at most the cut.")]
    pub fn of(scan: &Scan, prefix: TriePrefix, basis: TransactionKey, origin: Option<FragmentOrigin>, mut bounds: TemporalBounds, timezone: &str) -> Self {
        let mut scan = Scan { valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default, ..scan.clone() };
        if !scan.predicates.iter().all(portable) {
            scan.predicates.clear();
        }
        scan.access = rtdb_plan::ScanAccess::default();
        // The wire bounds are limited by the coordinator's admitted transaction head.
        let t_cut = basis.system_time;
        let upper = t_cut.following_or_last();
        if fragment_step::needs_cap(bounds.system_time.upper().0, upper.0) {
            let start = fragment_step::capped_start(bounds.system_time.lower().0, t_cut.0);
            bounds.system_time = Interval::new(rtdb_value::timestamp::Timestamp(start), upper).expect("a nonempty interval up to the basis");
        }
        Self { scan, prefix, basis, origin, bounds, timezone: timezone.to_owned() }
    }

    /// Encodes a fragment request in typed CBOR directly into a budget-charged `FragmentBytes` buffer,
    /// preserving exact float bit patterns, durations, decimals, timestamps and nested values.
    pub fn encode_wire(&self, memory: &Arc<MemoryBudget>) -> Result<FragmentBytes> {
        if self.scan.predicates.iter().any(|predicate| !portable(predicate)) {
            return Err(invalid(crate::errors::FRAGMENT_PREDICATE, "A scan fragment carries only portable predicates"));
        }
        let mut encoded = FragmentBytes::new(memory);
        let refused = |error: &dyn std::fmt::Display| {
            invalid(rtdb_format::errors::FRAGMENT_ENCODE, format!("Failed to encode scan fragment: {error}"))
        };
        encoded.write_all(FRAGMENT).map_err(|error| refused(&error))?;
        ciborium::into_writer(self, &mut encoded).map_err(|error| refused(&error))?;
        Ok(encoded)
    }

    /// Decodes a typed CBOR fragment request and verifies that every carried predicate is portable.
    pub fn decode_wire(bytes: &[u8]) -> Result<Self> {
        let bytes = format_tag::body(FRAGMENT, bytes)
            .ok_or_else(|| invalid(rtdb_format::errors::FRAGMENT_DECODE, "The scan fragment has another format"))?;
        let fragment: Self = rtdb_storage_encoding::cbor_record::decode(bytes)
            .map_err(|error| invalid(rtdb_format::errors::FRAGMENT_DECODE, format!("Failed to decode scan fragment: {error}")))?;
        if fragment.scan.predicates.iter().any(|predicate| !portable(predicate)) {
            return Err(invalid(crate::errors::FRAGMENT_PREDICATE, "A scan fragment carries only portable predicates"));
        }
        Ok(fragment)
    }
}

/// Evaluates a delegated scan fragment at the coordinator's exact admitted basis and encodes its
/// output batches as Arrow IPC inside a budget-charged `FragmentBytes` buffer.
pub async fn evaluate_fragment_batches<F>(
    snapshot: &Snapshot,
    storage: &Arc<BufferPool>,
    fragment: &ScanFragment,
    memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
    open: F,
) -> Result<FragmentBytes>
where
    F: FnOnce() -> Result<BoxBatchCursor>,
{
    if !fragment_step::can_serve(
        snapshot.has_overlays(), snapshot.system_time_cap().map(|time| time.0), fragment.basis.system_time.0,
    )
        || !snapshot.records_transaction(storage, memory, cancellation, fragment.basis).await?
    {
        return Err(Anomaly::from_code(crate::errors::FRAGMENT_BASIS, format!("This node cannot serve the fragment's basis {:?}", fragment.basis)));
    }
    let mut batches = open()?;
    let mut encoded = FragmentBytes::new(memory);
    while let Some(batch) = batches.next_batch().await? {
        encode_batch(&batch, memory, &mut encoded)?;
    }
    Ok(encoded)
}

/// Decides whether a placed database's scans are split, and runs each fragment on the node it belongs to.
#[async_trait::async_trait]
pub trait ScanFragmenter: Send + Sync {
    /// The depth a scan of `table` splits at, given the bytes of persisted tries the whole database holds; `None` scans it whole.
    fn depth(&self, database: &str, table: &TableRef, persisted_bytes: u64) -> Option<FragmentDepth>;
    /// The fragment's rows as encoded by `evaluate_fragment_batches` on the node it belongs to, or `None` when that node is this one.
    /// An unavailable reader or a declined fragment leaves the coordinator to scan its own capture.
    /// Definite erasure and retired-basis refusals fail the scan regardless of their anomaly category.
    /// The reply is charged to `memory` as it is read, and stays charged with every batch that is decoded from it.
    async fn dispatch(&self, fragment: &ScanFragment, memory: &Arc<MemoryBudget>) -> Result<Option<FragmentReply>>;

    /// Starts caller-owned work. Dropping the returned future abandons the dispatch.
    fn start(&self, work: FragmentDispatch) -> FragmentDispatch { work }
}

pub type FragmentDispatch = BoxFuture<'static, Result<Option<FragmentReply>>>;
pub type FragmentReply = BoxFuture<'static, Result<FragmentBytes>>;

#[cfg(test)]
mod tests {
    use super::*;
    use {rtdb_value::timestamp::Timestamp, rtdb_storage_encoding::value::Value};

    #[test]
    fn the_prefixes_of_a_depth_cover_every_iid_once_in_order() {
        let prefixes = FragmentDepth::new(2).unwrap().prefixes();
        assert_eq!(prefixes.len(), 16);
        assert_eq!(prefixes.first().unwrap().range().unwrap().0, Iid([0; 16]));
        assert_eq!(prefixes.last().unwrap().range().unwrap().1, Iid([u8::MAX; 16]));
        for pair in prefixes.windows(2) {
            let next = u128::from_be_bytes(pair[0].range().unwrap().1.0).checked_add(1).unwrap();
            assert_eq!(next.to_be_bytes(), pair[1].range().unwrap().0.0, "{} and {} leave no gap and do not overlap", pair[0], pair[1]);
        }
        assert!(FragmentDepth::new(0).is_err() && FragmentDepth::new(5).is_err() && TriePrefix::new(vec![4]).is_err());
    }

    fn fragment(predicates: Vec<rtdb_plan::Expr>) -> ScanFragment {
        fragment_through(rtdb_plan::ScanAccess::default(), predicates)
    }

    fn fragment_through(access: rtdb_plan::ScanAccess, predicates: Vec<rtdb_plan::Expr>) -> ScanFragment {
        use rtdb_plan::{QualifiedTable, TableBinding};
        let scan = Scan {
            table: TableBinding::new(QualifiedTable { database: "db".into(), table: TableRef::new("public", "docs") }, None, Default::default()),
            columns: Vec::new(), valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access, predicates, nullness: Default::default(), includes_expired: false,
        };
        ScanFragment::of(
            &scan, TriePrefix::new(vec![]).unwrap(), TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(1) },
            None, TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, "UTC",
        )
    }

    #[test]
    fn cbor_fragment_wire_codec_preserves_exact_float_bits_and_typed_literals() {
        use rtdb_plan::{BinaryOp, Expr};
        use rtdb_storage_encoding::{decimal_text::DecimalValue, logical::TimeUnit};

        let nan = f64::from_bits(0xfff8_0000_0000_1234);
        let vector = Value::list(vec![Value::F32(-0.0), Value::Null, Value::F64(nan)]);
        let text = Expr::Literal(Value::Utf8("2026-01-01".into()));
        let timestamp = Expr::Literal(Value::instant(1, TimeUnit::Microsecond, "UTC"));
        let original = fragment(vec![
            Expr::binary(BinaryOp::Eq, timestamp, text.clone()),
            Expr::Literal(Value::Bool(false)),
            Expr::Literal(Value::Struct(rtdb_storage_encoding::ordered::StructFields::from([
                ("embedding".into(), vector),
                ("omitted".into(), Value::Undefined),
                ("empty".into(), Value::list(Vec::new())),
                ("fixed_empty".into(), Value::FixedSizeList(Vec::new().into())),
            ]))),
            Expr::DurationLiteral((i64::MAX, 999).try_into().unwrap()),
            Expr::Literal(Value::Time { value: i64::MIN, unit: TimeUnit::Millisecond, bit_width: 32 }),
            Expr::Literal(Value::Decimal(DecimalValue {
                unscaled: vec![0x80, 0x00, 0xff], precision: 999, scale: -200, bit_width: 24,
            })),
            Expr::Literal(Value::Uri("bad uri".into())),
            Expr::call(rtdb_plan::ScalarId::RegexpReplace, vec![text, Expr::Literal(Value::Utf8("a".into())), Expr::Literal(Value::Utf8("b".into()))]).unwrap(),
        ]);
        let memory = MemoryBudget::new(4 << 20);
        let bytes = original.encode_wire(&memory).unwrap();
        let decoded = ScanFragment::decode_wire(bytes.as_slice()).unwrap();
        assert_eq!(decoded.prefix, original.prefix);
        assert_eq!(decoded.basis, original.basis);
        assert_eq!(decoded.bounds, original.bounds);
        assert_eq!(decoded.timezone, original.timezone);
        assert_eq!(decoded.scan.predicates.len(), original.scan.predicates.len());
        let Expr::Literal(value) = &decoded.scan.predicates[2] else { panic!("record literal") };
        let embedding = value.field("embedding").unwrap().list_view().unwrap();
        assert!(embedding.is_float());
        let Some(&Value::F32(neg_zero)) = embedding.get(0).as_deref() else { panic!("f32") };
        assert_eq!(neg_zero.to_bits(), (-0.0f32).to_bits());
        assert_eq!(embedding.get(1).as_deref(), Some(&Value::Null));
        let Some(&Value::F64(decoded_nan)) = embedding.get(2).as_deref() else { panic!("f64") };
        assert_eq!(decoded_nan.to_bits(), nan.to_bits());
        assert_eq!(decoded.scan.predicates[4], original.scan.predicates[4]);
        assert_eq!(decoded.scan.predicates[5], original.scan.predicates[5]);
        assert_eq!(decoded.scan.predicates[6], original.scan.predicates[6]);
        drop(bytes);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_name_that_is_looked_up_for_the_session_stays_at_the_node_that_holds_it() {
        use rtdb_plan::{BinaryOp, Expr, ScalarId};
        let text = |value: &str| Expr::Literal(Value::Utf8(value.into()));
        let table = Expr::cast(text("orders"), rtdb_plan::CastTarget::RegClass).unwrap();
        let user = Expr::call(ScalarId::CurrentUser, vec![]).unwrap();
        let regclass = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::RegClass);
        let listed = Expr::cast(text("{orders}"), rtdb_plan::CastTarget::List(Box::new(rtdb_plan::CastTarget::RegClass))).unwrap();
        let named = Expr::cast(Expr::Column { id: rtdb_plan::ColumnId(1), data_type: regclass }, rtdb_plan::CastTarget::SqlText).unwrap();
        let equals = |left, right| Expr::binary(BinaryOp::Eq, left, right);
        for predicate in [
            equals(table, Expr::Literal(Value::I64(1))), equals(text("alice"), user), equals(listed.clone(), listed), equals(named, text("orders")),
            equals(Expr::Literal(Value::RegClass(7)), Expr::Literal(Value::I64(7))),
        ] {
            assert!(!portable(&predicate));
            assert!(fragment(vec![predicate]).scan.predicates.is_empty());
        }
    }

    #[test]
    fn a_fragment_carries_neither_the_points_nor_the_index_claim_of_its_scan() {
        let claim = Some(Box::new(rtdb_plan::AccessClaim {
            kind: rtdb_schema_vocab::index_declaration::KindId::literal("sql-ordered"), declaration_name: "by_age".into(), declaration_generation: 1,
            shape: rtdb_plan::ClaimShape::Narrow, cost: 30, payload: vec![2, 9, 9],
        }));
        for access in [
            rtdb_plan::ScanAccess::Full { claim: claim.clone() },
            rtdb_plan::ScanAccess::Points { iids: [Iid([1; 16])].into(), claim },
        ] {
            assert_eq!(fragment_through(access, Vec::new()).scan.access, rtdb_plan::ScanAccess::default());
        }
    }

    #[test]
    fn fragment_does_not_move_a_conjunct_across_a_parameter_guard() {
        use rtdb_plan::Expr;
        let guard = Expr::Parameter {
            index: 0,
            data_type: rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Bool),
        };
        let later = Expr::Literal(Value::Bool(false));
        assert!(fragment(vec![guard, later.clone()]).scan.predicates.is_empty());
        assert_eq!(fragment(vec![later.clone()]).scan.predicates, vec![later]);
    }

    #[test]
    fn fragment_wire_codec_refuses_non_portable_predicates() {
        let mut invalid_fragment = fragment(Vec::new());
        invalid_fragment.scan.predicates.push(rtdb_plan::Expr::Parameter {
            index: 0,
            data_type: rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64),
        });
        let memory = MemoryBudget::new(1 << 20);
        let err = invalid_fragment.encode_wire(&memory).unwrap_err();
        assert_eq!(err.code.name, "rtdb.query/fragment-predicate");
        let mut raw = FRAGMENT.to_vec();
        ciborium::into_writer(&invalid_fragment, &mut raw).unwrap();
        let err = ScanFragment::decode_wire(&raw).unwrap_err();
        assert_eq!(err.code.name, "rtdb.query/fragment-predicate");
        let err = ScanFragment::decode_wire(&raw[FRAGMENT.len()..]).unwrap_err();
        assert_eq!(err.code, rtdb_format::errors::FRAGMENT_DECODE);
    }
}

