use std::sync::Arc;

use futures::future::BoxFuture;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Scan, TemporalFilter};
use rtdb_query_columnar::FragmentBytes;
use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, time::{Interval, TemporalBounds}, timestamp::Timestamp, position::TransactionKey, value::Value};
use serde::{Deserialize, Serialize};

mod literals;

/// The deepest split: 4^4 = 256 fragments.
const MAXIMUM_DEPTH: u8 = 4;

/// A run of base-four trie buckets from the root, naming the IIDs that share it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
pub struct TriePrefix(Vec<u8>);

impl TriePrefix {
    pub fn new(buckets: Vec<u8>) -> Result<Self> {
        if buckets.len() > usize::from(MAXIMUM_DEPTH) || buckets.iter().any(|bucket| *bucket > 3) {
            return Err(invalid("trie-prefix", format!("A fragment prefix is at most {MAXIMUM_DEPTH} buckets of 0 to 3")));
        }
        Ok(Self(buckets))
    }
    pub fn buckets(&self) -> &[u8] { &self.0 }
    /// The lowest and highest IIDs under the prefix.
    pub fn range(&self) -> (Iid, Iid) {
        let mut lower = [0u8; 16];
        let mut upper = [u8::MAX; 16];
        for (depth, bucket) in self.0.iter().enumerate() {
            let shift = 6 - 2 * (depth % 4);
            lower[depth / 4] |= bucket << shift;
            upper[depth / 4] = (upper[depth / 4] & !(3 << shift)) | (bucket << shift);
        }
        (Iid(lower), Iid(upper))
    }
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
        if depth == 0 || depth > MAXIMUM_DEPTH { return Err(invalid("fragment-depth", format!("A scan splits by 1 to {MAXIMUM_DEPTH} trie buckets"))); }
        Ok(Self(depth))
    }
    pub fn prefixes(self) -> Vec<TriePrefix> {
        (0..4usize.pow(u32::from(self.0))).map(|index| {
            TriePrefix((0..self.0).rev().map(|position| ((index >> (2 * position)) & 3) as u8).collect())
        }).collect()
    }
}

/// The placed database the captured view reads: every node attached to it reads the same files.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FragmentOrigin {
    pub database: [u8; 16],
}

/// One slice of a scan, as a node other than the coordinator evaluates it: the table's rows under `prefix`, resolved within
/// `bounds` over the snapshot whose latest transaction is `basis`, projected to the scan's columns and filtered by those of its predicates any node evaluates alike.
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

/// Whether `predicate` evaluates alike on any node: it names no parameter or outer row, and calls nothing that reads the clock, the session or chance.
fn portable(predicate: &rtdb_plan::Expr) -> bool {
    const CONTEXTUAL: [&str; 9] = ["random", "now", "current_", "local", "snapshot_", "clock_", "statement_", "transaction_", "gen_random"];
    let mut portable = true;
    predicate.visit(&mut |expr| match expr {
        rtdb_plan::Expr::Parameter { .. } | rtdb_plan::Expr::Correlated { .. } => portable = false,
        rtdb_plan::Expr::Call { name, .. } if CONTEXTUAL.iter().any(|prefix| name.canonical().starts_with(prefix)) => portable = false,
        _ => {}
    });
    portable
}

impl ScanFragment {
    pub fn database(&self) -> &str { &self.scan.table.name.database }
    pub fn table(&self) -> &TableRef { &self.scan.table.name.table }

    /// The fragment of `scan` under `prefix`: its predicates and temporal filters stay with the coordinator, which filters
    /// the rows that come back, so the fragment carries only the projection and the bounds already evaluated.
    pub fn of(scan: &Scan, prefix: TriePrefix, basis: TransactionKey, origin: Option<FragmentOrigin>, mut bounds: TemporalBounds, timezone: &str) -> Self {
        // The reader filters by the predicates it would evaluate as the coordinator does; the coordinator filters its rows by all of them again.
        let predicates = scan.predicates.iter().filter(|predicate| portable(predicate)).cloned().collect();
        let mut scan = Scan { predicates, valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default, ..scan.clone() };
        scan.access.clear_points();
        // The wire bounds are limited by the coordinator's admitted transaction head.
        let t_cut = basis.system_time;
        let upper = Timestamp(t_cut.0.saturating_add(1));
        if bounds.system_time.upper() > upper {
            bounds.system_time = Interval::new(bounds.system_time.lower().min(t_cut), upper).expect("a nonempty interval up to the basis");
        }
        Self { scan, prefix, basis, origin, bounds, timezone: timezone.to_owned() }
    }
}

fn numeric_literal(expr: &rtdb_plan::Expr) -> Option<Value> {
    use rtdb_plan::Expr;
    let scalar = |value: &Value| matches!(value, Value::Null | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
        | Value::F16(_) | Value::F32(_) | Value::F64(_) | Value::Decimal(_));
    match expr {
        Expr::Literal(value @ (Value::List(values) | Value::FixedSizeList(values))) =>
            (!values.is_empty() && values.array().is_some()).then(|| value.clone()),
        Expr::List(items) if !items.is_empty() && items.iter().all(|expr| matches!(expr, Expr::Literal(value) if scalar(value))) => {
            let mut values = rtdb_value::list_value::ListBuilder::with_capacity(items.len());
            for item in items {
                let Expr::Literal(value) = item else { unreachable!("checked literal list") };
                values.push(value.clone());
            }
            Some(Value::List(values.finish()))
        }
        _ => None,
    }
}

/// Decides whether a placed database's scans are split, and runs each fragment on the node it belongs to.
#[async_trait::async_trait]
pub trait ScanFragmenter: Send + Sync {
    /// The depth a scan of `table` splits at, given the bytes of persisted tries the whole database holds; `None` scans it whole.
    fn depth(&self, database: &str, table: &TableRef, persisted_bytes: u64) -> Option<FragmentDepth>;
    /// The fragment's rows as encoded by `encode_fragment` on the node it belongs to, or `None` when that node is this one.
    /// An unavailable reader or a declined fragment leaves the coordinator to scan its own capture.
    /// Definite erasure and retired-basis refusals fail the scan regardless of their anomaly category.
    async fn dispatch(&self, fragment: &ScanFragment) -> Result<Option<Vec<u8>>>;

    async fn dispatch_reply(&self, fragment: &ScanFragment, memory: &Arc<MemoryBudget>) -> Result<Option<FragmentReply>> {
        let Some(bytes) = self.dispatch(fragment).await? else { return Ok(None) };
        let memory = Arc::clone(memory);
        Ok(Some(Box::pin(async move { FragmentBytes::from_vec(bytes, &memory) })))
    }

    /// Starts caller-owned work. Dropping the returned future abandons the dispatch.
    fn start(&self, work: FragmentDispatch) -> FragmentDispatch { work }
}

pub type FragmentDispatch = BoxFuture<'static, Result<Option<FragmentReply>>>;
pub type FragmentReply = BoxFuture<'static, Result<FragmentBytes>>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_prefixes_of_a_depth_cover_every_iid_once_in_order() {
        let prefixes = FragmentDepth::new(2).unwrap().prefixes();
        assert_eq!(prefixes.len(), 16);
        assert_eq!(prefixes.first().unwrap().range().0, Iid([0; 16]));
        assert_eq!(prefixes.last().unwrap().range().1, Iid([u8::MAX; 16]));
        for pair in prefixes.windows(2) {
            let next = u128::from_be_bytes(pair[0].range().1.0).checked_add(1).unwrap();
            assert_eq!(next.to_be_bytes(), pair[1].range().0.0, "{} and {} leave no gap and do not overlap", pair[0], pair[1]);
        }
        assert!(FragmentDepth::new(0).is_err() && FragmentDepth::new(5).is_err() && TriePrefix::new(vec![4]).is_err());
    }

    fn fragment(predicates: Vec<rtdb_plan::Expr>) -> ScanFragment {
        use rtdb_plan::{QualifiedTable, TableBinding};
        let scan = Scan {
            table: TableBinding::new(QualifiedTable { database: "db".into(), table: TableRef::new("public", "docs") }, None, Default::default()),
            columns: Vec::new(), valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates, nullness: Default::default(),
        };
        ScanFragment::of(
            &scan, TriePrefix::new(vec![]).unwrap(), TransactionKey { tx_id: rtdb_value::position::TxId(1), system_time: Timestamp(1) },
            None, TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, "UTC",
        )
    }

    #[test]
    fn fragment_argument_page_carries_typed_literals_outside_the_header() {
        use arrow_array::{Array, Float64Array, ListArray, UnionArray};
        use rtdb_plan::{BinaryOp, Expr};

        let nan = f64::from_bits(0xfff8_0000_0000_1234);
        let vector = Value::list(vec![Value::F32(-0.0), Value::Null, Value::F64(nan)]);
        let text = Expr::Literal(Value::Utf8("2026-01-01".into()));
        let timestamp = Expr::Literal(Value::Timestamp { value: 1, unit: rtdb_value::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()) });
        let original = fragment(vec![
            Expr::binary(BinaryOp::Eq, timestamp, text.clone()),
            Expr::Literal(Value::Bool(false)),
            Expr::Literal(Value::Struct(rtdb_value::ordered::StructFields::from([
                ("embedding".into(), vector),
                ("omitted".into(), Value::Undefined),
                ("empty".into(), Value::list(Vec::new())),
                ("fixed_empty".into(), Value::FixedSizeList(Vec::new().into())),
            ]))),
            Expr::DurationLiteral((i64::MAX, 999).try_into().unwrap()),
            Expr::regex_replace(text, rtdb_plan::RegexReplacement::default()),
        ]);
        let memory = MemoryBudget::new(4 << 20);
        let (mut wire, bytes) = original.for_wire(&memory).unwrap();
        for predicate in &wire.scan.predicates {
            predicate.visit(&mut |expr| assert!(!matches!(expr, Expr::Literal(_) | Expr::DurationLiteral(_) | Expr::RegexReplace { .. })));
        }
        let header = serde_json::to_string(&wire).unwrap();
        assert!(!header.contains("2026-01-01"));
        let read = rtdb_format::ipc::OwnedStream::read(bytes.as_slice(), &memory).unwrap();
        let page = read.pages()[0].batch();
        assert_eq!(page.column(1).data_type(), &arrow_schema::DataType::Utf8);
        assert_eq!(page.column(2).data_type(), &arrow_schema::DataType::Boolean);
        let recipe = page.column(page.num_columns() - 1).as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
        assert_eq!(recipe.column_by_name("pattern").unwrap().data_type(), &arrow_schema::DataType::Null);
        let record = page.column(3).as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
        let vector = record.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let components = vector.values().as_any().downcast_ref::<UnionArray>().unwrap();
        let position = components.value_offset(2);
        let wide = components.child(components.type_id(2)).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(wide.value(position).to_bits(), nan.to_bits());
        let charge = wire.bind_wire_literals(bytes.as_slice(), &memory).unwrap();
        assert_eq!(serde_json::to_vec(&wire).unwrap(), serde_json::to_vec(&original).unwrap());
        let Expr::Literal(value) = &wire.scan.predicates[2] else { panic!("record literal") };
        assert!(value.field("embedding").unwrap().list_view().unwrap().is_float());
        drop((wire, bytes, charge, read));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn wide_scalar_literals_keep_their_original_bits_and_type_in_typed_columns() {
        use arrow_array::{Array, BinaryArray, Int64Array, StringArray, StructArray, UInt16Array};
        use rtdb_value::{decimal_text::DecimalValue, logical::TimeUnit};

        let original = fragment(vec![
            rtdb_plan::Expr::Literal(Value::Time { value: i64::MIN, unit: TimeUnit::Millisecond, bit_width: 32 }),
            rtdb_plan::Expr::Literal(Value::Decimal(DecimalValue {
                unscaled: vec![0x80, 0x00, 0xff], precision: 999, scale: -200, bit_width: 24,
            })),
            rtdb_plan::Expr::Literal(Value::Uri("bad uri".into())),
        ]);
        let memory = MemoryBudget::new(4 << 20);
        let (mut wire, bytes) = original.for_wire(&memory).unwrap();
        let read = rtdb_format::ipc::OwnedStream::read(bytes.as_slice(), &memory).unwrap();
        let page = read.pages()[0].batch();
        let time = page.column(0).as_any().downcast_ref::<StructArray>().unwrap();
        let value = time.column_by_name("value").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(value.value(0), i64::MIN);
        let decimal = page.column(1).as_any().downcast_ref::<StructArray>().unwrap();
        let width = decimal.column_by_name("bit_width").unwrap().as_any().downcast_ref::<UInt16Array>().unwrap();
        let coefficient = decimal.column_by_name("unscaled").unwrap().as_any().downcast_ref::<BinaryArray>().unwrap();
        assert_eq!(width.value(0), 24);
        assert_eq!(coefficient.value(0), &[0x80, 0x00, 0xff]);
        let uri = page.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(uri.value(0), "bad uri");
        let _reservation = wire.bind_wire_literals(bytes.as_slice(), &memory).unwrap();
        assert_eq!(wire, original);
    }

    #[test]
    fn regex_literal_arguments_use_arrow_and_raw_forms_preserve_their_syntax() {
        use arrow_array::{BinaryArray, Int64Array, StringArray, StructArray};
        use rtdb_plan::{Expr, RegexFormBuilder, RegexReplacement};

        let source = Expr::Literal(Value::Utf8("txt".into()));
        let mut builder = RegexFormBuilder::new_untracked();
        builder.begin_literal().unwrap();
        builder.value_text("p.*").unwrap();
        builder.end().unwrap();
        let pattern = builder.finish().unwrap();
        let mut builder = RegexFormBuilder::new_untracked();
        builder.begin_literal().unwrap();
        builder.value_leaf(&Value::I64(i64::MAX)).unwrap();
        builder.end().unwrap();
        let start = builder.finish().unwrap();
        let mut builder = RegexFormBuilder::new_untracked();
        builder.symbol("raw-pattern").unwrap();
        let symbol = builder.finish().unwrap();
        let original = fragment(vec![
            Expr::regex_replace(source.clone(), RegexReplacement { pattern, start, ..Default::default() }),
            Expr::regex_replace(source, RegexReplacement { pattern: symbol, ..Default::default() }),
        ]);
        let memory = MemoryBudget::new(4 << 20);
        let (mut wire, bytes) = original.for_wire(&memory).unwrap();
        let read = rtdb_format::ipc::OwnedStream::read(bytes.as_slice(), &memory).unwrap();
        let page = read.pages()[0].batch();
        let recipe = page.column(1).as_any().downcast_ref::<StructArray>().unwrap();
        let pattern = recipe.column_by_name("pattern").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let start = recipe.column_by_name("start").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(pattern.value(0), "p.*");
        assert_eq!(start.value(0), i64::MAX);
        assert!(page.column(3).as_any().is::<BinaryArray>());
        let _reservation = wire.bind_wire_literals(bytes.as_slice(), &memory).unwrap();
        assert_eq!(wire, original);
    }
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}
