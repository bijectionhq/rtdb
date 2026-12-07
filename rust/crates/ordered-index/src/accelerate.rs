use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field};
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, Narrowing, ScanRequest};
use rtdb_query_scan::{ConstantEvaluator, OrderedIidBuffer};
use rtdb_value::{error::{AnomalyCategory, Result}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use super::{
    Definition, Exclusive, OrderedIndexRuntime, definitions,
    key::{Atom, AtomRef, Bucket, family},
    maintenance::{cancelled, open_index, read_root, source_frontier},
    postings::Tuple,
    tree::{Cursor, Hit, KeyRef, Root, Tree},
};

const MAX_CANDIDATES: usize = 16_384;

pub struct OrderedIndexAccelerator {
    runtime: OrderedIndexRuntime,
}

impl OrderedIndexAccelerator {
    pub fn new(runtime: OrderedIndexRuntime) -> Self { Self { runtime } }
}

async fn collect_candidates(request: &ScanRequest<'_>, runtime: OrderedIndexRuntime) -> Result<Option<OrderedIidBuffer>> {
    let table = &request.scan.table.name.table;
    if table.schema == super::CATALOG.0
        || request.iid_scope().is_some()
        || !request.bounds.system_time.is_point()
        || !request.bounds.valid_time.is_point()
        || request.scan.predicates.is_empty()
    {
        return Ok(None);
    }
    let collected: Result<_> = async {
        let Some(read) = request.read.narrowed_to(request.snapshot) else {
            return Ok(None);
        };
        let Some(definitions) = definitions(
            request.database,
            &read,
            request.memory,
            request.current_time,
            request.cancellation,
            runtime.caches,
        )
        .await? else {
            return Ok(None);
        };
        let constants = Constants { evaluator: request.constants, atoms: Exclusive::new(runtime.caches, HashMap::new()) };
        for definition in definitions
            .iter()
            .filter(|definition| definition.table == request.scan.table.name.table)
        {
            let fields: Vec<_> = definition
                .columns
                .iter()
                .map(|column| request.scan.columns.iter().find(|field| &field.name == column))
                .collect();
            let range = Range::bind(request, &fields, &constants).await?;
            if range.is_open() {
                continue;
            }
            if let Some(ids) = seek_candidates(request, definition, range, runtime).await? {
                return Ok(Some(ids));
            }
        }
        Ok(None)
    }.await;
    match collected {
        Err(error) if error.category != AnomalyCategory::Interrupted => Ok(None),
        result => result,
    }
}

#[async_trait]
impl IndexAccess for OrderedIndexAccelerator {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Ordered => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        match ask {
            IndexAsk::Ordered => {
                let Some(ids) = collect_candidates(&request, self.runtime).await? else { return Ok(None); };
                Ok(Some(Narrowing::Candidates(ids.into_sorted_membership()?)))
            }
            _ => Ok(None),
        }
    }
}

async fn seek_candidates(
    request: &ScanRequest<'_>,
    definition: &Definition,
    range: Range,
    runtime: OrderedIndexRuntime,
) -> Result<Option<OrderedIidBuffer>> {
    let through = source_frontier(request.snapshot, &definition.table);
    let (pages, checkpoint) = open_index(request.storage, request.snapshot, definition, request.memory, runtime.caches).await?;
    if checkpoint.is_none() && through >= 0 {
        return Ok(None);
    }
    let scope = checkpoint.as_ref().map_or(0, |checkpoint| checkpoint.scope);
    let tree = Tree::new(request.storage, &pages, request.memory, scope, runtime).await?;
    let system_at = request.bounds.system_time.lower();
    let Some(root) = read_root(
        &tree,
        definition,
        request.snapshot,
        checkpoint,
        system_at,
        request.cancellation,
    )
    .await?
    else {
        return Ok(None);
    };
    let mut scan = PostingScan::open(
        tree, root, request.bounds.valid_time.lower(), range, false, definition.columns.len(),
        request.cancellation,
    ).await?;
    let mut selected = OrderedIidBuffer::with_capacity(0, request.memory)?;
    let mut chunk = OrderedIidBuffer::with_capacity(128, request.memory)?;
    while let Some(head) = scan.next().await? {
        if scan.cancellation.is_cancelled() { return Err(cancelled()); }
        chunk.push(head.address().iid);
        if chunk.len() == 128 {
            if !selected.merge_distinct(chunk, MAX_CANDIDATES)? {
                return Ok(None);
            }
            chunk = OrderedIidBuffer::with_capacity(128, request.memory)?;
        }
    }
    if !chunk.is_empty() && !selected.merge_distinct(chunk, MAX_CANDIDATES)? {
        return Ok(None);
    }
    Ok(Some(selected))
}

struct Constants<'a> {
    evaluator: &'a dyn ConstantEvaluator,
    atoms: Exclusive<HashMap<usize, Option<Atom>>>,
}

impl Constants<'_> {
    async fn atom(&self, expression: &Expr) -> Result<Option<Atom>> {
        let key = std::ptr::from_ref(expression) as usize;
        if let Some(value) = self.atoms.with(|atoms| atoms.get(&key).cloned()) { return Ok(value); }
        let value = self.evaluator.constant(expression).await?.as_ref().and_then(Atom::of);
        self.atoms.with(|atoms| atoms.insert(key, value.clone()));
        Ok(value)
    }
}

trait BoundAtom {
    fn view(&self) -> AtomRef<'_>;
}

impl BoundAtom for Atom {
    fn view(&self) -> AtomRef<'_> { self.borrowed() }
}

impl BoundAtom for AtomRef<'_> {
    fn view(&self) -> AtomRef<'_> { *self }
}

#[derive(Debug)]
struct Range<T = Atom> {
    prefix: Vec<T>,
    lower: Option<(T, bool)>,
    upper: Option<(T, bool)>,
    cursors: Vec<CursorBound<T>>,
}

impl<T> Default for Range<T> {
    fn default() -> Self {
        Self { prefix: Vec::new(), lower: None, upper: None, cursors: Vec::new() }
    }
}

impl Range<Atom> {
    fn is_open(&self) -> bool {
        self.prefix.is_empty()
            && self.lower.is_none()
            && self.upper.is_none()
            && self.cursors.is_empty()
    }

    async fn bind(request: &ScanRequest<'_>, fields: &[Option<&Field>], constants: &Constants<'_>) -> Result<Self> {
        let mut conjuncts = Vec::new();
        for predicate in &request.scan.predicates {
            collect_conjuncts(predicate, &mut conjuncts);
        }
        let mut range = Self::default();
        for field in fields {
            let Some(field) = field else {
                break;
            };
            let Some(family) = family(&field.data_type) else {
                break;
            };
            let mut equal = None;
            for predicate in &conjuncts {
                let Expr::Binary { op, left, right } = predicate else {
                    continue;
                };
                let Some((op, constant)) = operands(field.id, *op, left, right) else {
                    continue;
                };
                let Some(atom) = constants.atom(constant).await?.filter(|atom| atom.family() == Some(family))
                else {
                    continue;
                };
                match op {
                    BinaryOp::Eq => equal = Some(atom),
                    BinaryOp::Gt | BinaryOp::GtEq => {
                        let bound = (atom, op == BinaryOp::Gt);
                        if range.lower.as_ref().is_none_or(|lower| &bound > lower) {
                            range.lower = Some(bound);
                        }
                    }
                    BinaryOp::Lt | BinaryOp::LtEq => {
                        let strict = op == BinaryOp::Lt;
                        if range.upper.as_ref().is_none_or(|(upper, was_strict)| {
                            atom < *upper || (atom == *upper && strict && !was_strict)
                        }) {
                            range.upper = Some((atom, strict));
                        }
                    }
                    _ => (),
                }
            }
            if let Some(equal) = equal {
                range.prefix.push(equal);
                range.lower = None;
                range.upper = None;
            } else {
                break;
            }
        }
        let suffix = &fields[range.prefix.len()..];
        for predicate in conjuncts {
            if let Some(cursor) = CursorBound::bind(constants, predicate, suffix).await? {
                range.cursors.push(cursor);
            }
        }
        Ok(range)
    }
}

impl<T: BoundAtom> Range<T> {
    fn position(&self, key: Tuple<'_>) -> Ordering {
        let prefix = key
            .iter()
            .zip(&self.prefix)
            .map(|(value, bound)| value.cmp(&bound.view()))
            .find(|order| *order != Ordering::Equal)
            .unwrap_or(Ordering::Equal);
        if prefix != Ordering::Equal {
            return prefix;
        }
        let Some(next) = key.get(self.prefix.len()) else {
            return Ordering::Equal;
        };
        if self.lower.as_ref().is_some_and(|(lower, strict)| {
            next < lower.view() || (*strict && next == lower.view())
        }) || self
            .cursors
            .iter()
            .any(|bound| bound.position(key, self.prefix.len()) == Ordering::Less)
        {
            return Ordering::Less;
        }
        if self.upper.as_ref().is_some_and(|(upper, strict)| {
            next > upper.view() || (*strict && next == upper.view())
        }) || self
            .cursors
            .iter()
            .any(|bound| bound.position(key, self.prefix.len()) == Ordering::Greater)
        {
            return Ordering::Greater;
        }
        Ordering::Equal
    }
}

#[derive(Debug)]
struct CursorBound<T> {
    key: Vec<T>,
    lower: bool,
    strict: bool,
    _allocation: Option<Arc<MemoryReservation>>,
}

impl CursorBound<Atom> {
    async fn bind(
        constants: &Constants<'_>,
        predicate: &Expr,
        fields: &[Option<&Field>],
    ) -> Result<Option<Self>> {
        let mut values = Vec::new();
        let Some(operator) = lexicographic(predicate, fields, &mut values) else {
            return Ok(None);
        };
        if values.len() < 2 {
            return Ok(None);
        }
        let mut key = Vec::with_capacity(values.len());
        for (constant, field) in values.into_iter().zip(fields.iter().flatten()) {
            let Some(expected) = family(&field.data_type) else {
                return Ok(None);
            };
            let Some(atom) = constants.atom(constant).await?.filter(|atom| atom.family() == Some(expected)) else {
                return Ok(None);
            };
            key.push(atom);
        }
        Ok(Some(Self {
            key,
            lower: matches!(operator, BinaryOp::Gt | BinaryOp::GtEq),
            strict: matches!(operator, BinaryOp::Gt | BinaryOp::Lt),
            _allocation: None,
        }))
    }
}

impl<T: BoundAtom> CursorBound<T> {
    fn position(&self, tuple: Tuple<'_>, offset: usize) -> Ordering {
        let order = tuple
            .iter()
            .skip(offset)
            .zip(&self.key)
            .map(|(value, bound)| value.cmp(&bound.view()))
            .find(|order| *order != Ordering::Equal)
            .unwrap_or(Ordering::Equal);
        match (order, self.lower, self.strict) {
            (Ordering::Less, true, _) | (Ordering::Equal, true, true) => Ordering::Less,
            (Ordering::Greater, false, _) | (Ordering::Equal, false, true) => Ordering::Greater,
            _ => Ordering::Equal,
        }
    }
}

fn compare_bound<'a>(predicate: &'a Expr, column: ColumnId) -> Option<(BinaryOp, &'a Expr)> {
    let Expr::Binary { op, left, right } = predicate else {
        return None;
    };
    operands(column, *op, left, right)
}

fn lexicographic<'a>(
    predicate: &'a Expr,
    fields: &[Option<&Field>],
    values: &mut Vec<&'a Expr>,
) -> Option<BinaryOp> {
    let (Some(field), tail) = fields.split_first()? else {
        return None;
    };
    if let Some((op @ (BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::Lt | BinaryOp::LtEq), constant)) =
        compare_bound(predicate, field.id)
    {
        values.push(constant);
        return Some(op);
    }
    let Expr::Binary {
        op: BinaryOp::Or,
        left,
        right,
    } = predicate
    else {
        return None;
    };
    let (op, constant, rest) = lexicographic_parts(left, right, field.id)
        .or_else(|| lexicographic_parts(right, left, field.id))?;
    values.push(constant);
    let end = lexicographic(rest, tail, values)?;
    matches!(
        (op, end),
        (BinaryOp::Gt, BinaryOp::Gt | BinaryOp::GtEq)
            | (BinaryOp::Lt, BinaryOp::Lt | BinaryOp::LtEq)
    )
    .then_some(end)
}

fn lexicographic_parts<'a>(
    outer: &'a Expr,
    inner: &'a Expr,
    column: ColumnId,
) -> Option<(BinaryOp, &'a Expr, &'a Expr)> {
    let (bound @ (BinaryOp::Gt | BinaryOp::Lt), constant) = compare_bound(outer, column)? else {
        return None;
    };
    let Expr::Binary {
        op: BinaryOp::And,
        left,
        right,
    } = inner
    else {
        return None;
    };
    for (equals, rest) in [
        (left.as_ref(), right.as_ref()),
        (right.as_ref(), left.as_ref()),
    ] {
        if compare_bound(equals, column) == Some((BinaryOp::Eq, constant)) {
            return Some((bound, constant, rest));
        }
    }
    None
}

fn collect_conjuncts<'a>(predicate: &'a Expr, output: &mut Vec<&'a Expr>) {
    if let Expr::Binary {
        op: BinaryOp::And,
        left,
        right,
    } = predicate
    {
        collect_conjuncts(left, output);
        collect_conjuncts(right, output);
    } else {
        output.push(predicate);
    }
}

fn operands<'a>(
    id: ColumnId,
    op: BinaryOp,
    left: &'a Expr,
    right: &'a Expr,
) -> Option<(BinaryOp, &'a Expr)> {
    let column =
        |expression: &Expr| matches!(expression, Expr::Column { id: column, .. } if *column == id);
    let constant =
        |expression: &Expr| matches!(expression, Expr::Literal(_) | Expr::Parameter { .. });
    if column(left) && constant(right) {
        return Some((op, right));
    }
    if !column(right) || !constant(left) {
        return None;
    }
    let reversed = match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        BinaryOp::Eq => BinaryOp::Eq,
        _ => return None,
    };
    Some((reversed, left))
}

struct PostingScan<T> {
    heap: BinaryHeap<Head>,
    cursors: Vec<Cursor>,
    buckets: Vec<Bucket>,
    advanced: Option<usize>,
    range: Range<T>,
    reverse: bool,
    width: usize,
    cancellation: CancellationToken,
    _scratch: Arc<MemoryReservation>,
    tree: Tree,
}

impl<T: BoundAtom + Send + Sync> PostingScan<T> {
    async fn open(
        tree: Tree,
        root: Root,
        valid_at: Timestamp,
        range: Range<T>,
        reverse: bool,
        width: usize,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let buckets = Bucket::at(valid_at);
        let capacity = buckets.len();
        let scratch = tree.memory.reserve(
            capacity * (size_of::<Bucket>() + size_of::<Cursor>() + size_of::<Head>()),
        )?;
        let mut scan = Self {
            heap: BinaryHeap::with_capacity(capacity),
            cursors: (0..capacity).map(|_| Cursor::new(root.clone(), reverse)).collect(),
            buckets: buckets.collect(),
            advanced: None,
            range,
            reverse,
            width,
            cancellation: cancellation.clone(),
            _scratch: scratch,
            tree,
        };
        for slot in 0..capacity {
            scan.advance(slot).await?;
        }
        Ok(scan)
    }

    async fn advance(&mut self, slot: usize) -> Result<()> {
        if self.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        if let Some(head) = next(
            &mut self.cursors[slot],
            &self.tree,
            &self.range,
            self.buckets[slot],
            slot,
            self.reverse,
        )
        .await?
        {
            self.heap.push(head);
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<Head>> {
        if let Some(slot) = self.advanced.take() {
            self.advance(slot).await?;
        }
        let Some(head) = self.heap.pop() else {
            return Ok(None);
        };
        self.advanced = Some(head.slot);
        if head.tuple().len() != self.width {
            return Err(super::format_error(
                "Posting width differs from its index definition",
            ));
        }
        Ok(Some(head))
    }
}

async fn next(
    cursor: &mut Cursor,
    tree: &Tree,
    range: &Range<impl BoundAtom>,
    bucket: Bucket,
    slot: usize,
    reverse: bool,
) -> Result<Option<Head>> {
    let hit = cursor
        .next(tree, |key| match key {
            KeyRef::Posting(candidate, tuple, _) => {
                candidate.cmp(&bucket).then_with(|| range.position(tuple))
            }
            KeyRef::Row(_) | KeyRef::Revision(_) => Ordering::Greater,
        })
        .await?;
    let Some(hit) = hit else {
        return Ok(None);
    };
    if !matches!(hit.key(), KeyRef::Posting(..)) {
        return Err(super::format_error(
            "Ordered index seek escaped its posting prefix",
        ));
    }
    Ok(Some(Head {
        hit,
        slot,
        reverse,
    }))
}

#[derive(Clone)]
struct Head {
    hit: Hit,
    slot: usize,
    reverse: bool,
}

impl Head {
    fn address(&self) -> super::tree::AddressRef<'_> {
        let KeyRef::Posting(_, _, address) = self.hit.key() else {
            unreachable!("head is a posting")
        };
        address
    }

    fn tuple(&self) -> Tuple<'_> {
        let KeyRef::Posting(_, tuple, _) = self.hit.key() else {
            unreachable!("head is a posting")
        };
        tuple
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Head {}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        let order = self
            .tuple()
            .compare(other.tuple())
            .then_with(|| self.address().compare(other.address()))
            .then_with(|| self.slot.cmp(&other.slot));
        if self.reverse { order } else { order.reverse() }
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_seek_reuses_bound_atoms_and_caches_ineligible_literals() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        struct Evaluator(AtomicUsize);
        #[async_trait]
        impl ConstantEvaluator for Evaluator {
            async fn constant(&self, expression: &Expr) -> Result<Option<rtdb_value::value::Value>> {
                self.0.fetch_add(1, AtomicOrdering::Relaxed);
                let Expr::Literal(value) = expression else { unreachable!() };
                Ok(Some(value.clone()))
            }
        }
        let evaluator = Evaluator(AtomicUsize::new(0));
        let constants = Constants { evaluator: &evaluator, atoms: Exclusive::new(crate::effects::test::RUNTIME.caches, HashMap::new()) };
        let negative = Expr::Literal(rtdb_value::value::Value::F64(-0.0));
        let positive = Expr::Literal(rtdb_value::value::Value::F64(1.0));
        let first = constants.atom(&negative).await.unwrap();
        assert_eq!(first, None);
        assert_eq!(first, constants.atom(&negative).await.unwrap());
        assert_ne!(first, constants.atom(&positive).await.unwrap());
        assert_eq!(evaluator.0.load(AtomicOrdering::Relaxed), 2);
    }
}
