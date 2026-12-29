// Why a frame of the log is never decoded by another schema than its own: the text that the id is taken from tells the whole
// schema. Two schemas with one id would be two texts with the same 128 bits of SHA-256, which nothing here rules out.

use crate::big_endian::{bytes, bytes32, ends, heads, value_bytes32};
use crate::column_type::{ColumnKind, ColumnTree};
use crate::schema_text::*;
use vstd::prelude::*;

verus! {

pub open spec fn same_pairs(a: ColumnTree<'_>, b: ColumnTree<'_>) -> bool {
    a.pairs.len() == b.pairs.len() && forall|at: int| 0 <= at < a.pairs.len()
        ==> (#[trigger] a.pairs[at]).0@ == b.pairs[at].0@ && a.pairs[at].1@ == b.pairs[at].1@
}

/// The same type, with the same columns below it in the same order.
pub open spec fn same_type(a: ColumnTree<'_>, b: ColumnTree<'_>) -> bool
    decreases a, 1int,
{
    &&& a.kind == b.kind
    &&& zoned(a.kind) ==> a.zone@ == b.zone@
    &&& a.children.len() == b.children.len()
    &&& forall|at: int| 0 <= at < a.children.len() ==> same_child(a.kind, #[trigger] a.children[at], b.children[at])
}

pub open spec fn same_child(parent: ColumnKind, a: ColumnTree<'_>, b: ColumnTree<'_>) -> bool
    decreases a, 3int,
{
    if parent is Dictionary { same_type(a, b) } else { (parent is Union ==> a.tag == b.tag) && same_field(a, b) }
}

/// The same name, nullability, type and metadata.
pub open spec fn same_field(a: ColumnTree<'_>, b: ColumnTree<'_>) -> bool
    decreases a, 2int,
{
    a.name@ == b.name@ && a.nullable == b.nullable && same_type(a, b) && same_pairs(a, b)
}

pub proof fn a_part_is_told(a: &[u8], b: &[u8], x: Seq<u8>, y: Seq<u8>)
    requires named(a) + x == named(b) + y,
    ensures a@ == b@, x == y,
{
    assert(named(a) + x =~= bytes(a.len() as u64) + (a@ + x));
    assert(named(b) + y =~= bytes(b.len() as u64) + (b@ + y));
    ends(a.len() as u64, b.len() as u64, a@ + x, b@ + y);
    heads(a@, b@, x, y);
}

pub proof fn pairs_are_told(a: ColumnTree<'_>, b: ColumnTree<'_>, count: int, x: Seq<u8>, y: Seq<u8>)
    requires
        0 <= count <= a.pairs.len(), count <= b.pairs.len(),
        pairs_text(a.pairs@, count) + x == pairs_text(b.pairs@, count) + y,
    ensures
        x == y,
        forall|at: int| 0 <= at < count ==> (#[trigger] a.pairs[at]).0@ == b.pairs[at].0@ && a.pairs[at].1@ == b.pairs[at].1@,
    decreases count,
{
    reveal(pairs_text);
    if count > 0 {
        let (p, q) = (a.pairs[count - 1], b.pairs[count - 1]);
        assert(pairs_text(a.pairs@, count) + x =~= pairs_text(a.pairs@, count - 1) + (named(p.0) + (named(p.1) + x)));
        assert(pairs_text(b.pairs@, count) + y =~= pairs_text(b.pairs@, count - 1) + (named(q.0) + (named(q.1) + y)));
        pairs_are_told(a, b, count - 1, named(p.0) + (named(p.1) + x), named(q.0) + (named(q.1) + y));
        a_part_is_told(p.0, q.0, named(p.1) + x, named(q.1) + y);
        a_part_is_told(p.1, q.1, x, y);
    } else {
        assert(Seq::<u8>::empty() + x =~= x);
        assert(Seq::<u8>::empty() + y =~= y);
    }
}

pub proof fn metadata_is_told(a: ColumnTree<'_>, b: ColumnTree<'_>, x: Seq<u8>, y: Seq<u8>)
    requires meta_text(a) + x == meta_text(b) + y,
    ensures same_pairs(a, b), x == y,
{
    let (p, q) = (pairs_text(a.pairs@, a.pairs.len() as int), pairs_text(b.pairs@, b.pairs.len() as int));
    assert(meta_text(a) + x =~= bytes(a.pairs.len() as u64) + (p + x));
    assert(meta_text(b) + y =~= bytes(b.pairs.len() as u64) + (q + y));
    ends(a.pairs.len() as u64, b.pairs.len() as u64, p + x, q + y);
    pairs_are_told(a, b, a.pairs.len() as int, x, y);
}

/// The head of a column tells its kind. Only the width of run ends is told by the first child.
pub proof fn a_kind_is_told(a: ColumnKind, b: ColumnKind, x: Seq<u8>, y: Seq<u8>)
    requires head(a) + x == head(b) + y,
    ensures x == y, a == b || (a is RunEnds && b is RunEnds),
{
    assert((head(a) + x)[0] == number(a));
    assert((head(b) + y)[0] == number(b));
    assert(head(a).len() == head(b).len());
    heads(head(a), head(b), x, y);
    assert(params(a) =~= head(a).skip(1));
    assert(params(b) =~= head(b).skip(1));
    if params(a).len() > 0 { assert(params(a)[0] == params(b)[0]); }
    if params(a).len() > 1 { assert(params(a)[1] == params(b)[1]); }
    match (a, b) {
        (ColumnKind::FixedSizeBinary(wa), ColumnKind::FixedSizeBinary(wb)) => { value_bytes32(wa); value_bytes32(wb); }
        (ColumnKind::FixedSizeList(wa), ColumnKind::FixedSizeList(wb)) => { value_bytes32(wa); value_bytes32(wb); }
        _ => {}
    }
}

#[verifier::spinoff_prover]
pub proof fn children_are_told(a: ColumnTree<'_>, b: ColumnTree<'_>, count: int, x: Seq<u8>, y: Seq<u8>)
    requires
        0 <= count <= a.children.len(), count <= b.children.len(), (a.kind is Union) == (b.kind is Union),
        (a.kind is Dictionary) == (b.kind is Dictionary),
        forall|at: int| 0 <= at < a.children.len() ==> well(#[trigger] a.children[at]),
        forall|at: int| 0 <= at < b.children.len() ==> well(#[trigger] b.children[at]),
        children_text(a, count) + x == children_text(b, count) + y,
    ensures x == y, forall|at: int| 0 <= at < count ==> same_child(a.kind, #[trigger] a.children[at], b.children[at]),
    decreases a, 0int, count,
{
    reveal(children_text);
    if count > 0 {
        let (p, q) = (a.children[count - 1], b.children[count - 1]);
        let (s, t) = (child_text(a.kind, p), child_text(b.kind, q));
        assert(children_text(a, count) + x =~= children_text(a, count - 1) + (s + x));
        assert(children_text(b, count) + y =~= children_text(b, count - 1) + (t + y));
        children_are_told(a, b, count - 1, s + x, t + y);
        if a.kind is Dictionary {
            a_type_is_told(p, q, x, y);
        } else if a.kind is Union {
            assert(s + x =~= seq![octet(p.tag)] + (field_text(p) + x));
            assert(t + y =~= seq![octet(q.tag)] + (field_text(q) + y));
            heads(seq![octet(p.tag)], seq![octet(q.tag)], field_text(p) + x, field_text(q) + y);
            assert(seq![octet(p.tag)][0] == seq![octet(q.tag)][0]);
            a_field_is_told(p, q, x, y);
        } else {
            a_field_is_told(p, q, x, y);
        }
        assert(same_child(a.kind, p, q));
    } else {
        assert(Seq::<u8>::empty() + x =~= x);
        assert(Seq::<u8>::empty() + y =~= y);
    }
}

#[verifier::spinoff_prover]
pub proof fn a_type_is_told(a: ColumnTree<'_>, b: ColumnTree<'_>, x: Seq<u8>, y: Seq<u8>)
    requires well(a), well(b), type_text(a) + x == type_text(b) + y,
    ensures same_type(a, b), x == y,
    decreases a, 1int, 0int,
{
    reveal(well);
    let (p, q) = (children_text(a, a.children.len() as int), children_text(b, b.children.len() as int));
    let (s, t) = (count_text(a) + (p + x), count_text(b) + (q + y));
    assert(type_text(a) + x =~= head(a.kind) + (zone_text(a) + s));
    assert(type_text(b) + y =~= head(b.kind) + (zone_text(b) + t));
    a_kind_is_told(a.kind, b.kind, zone_text(a) + s, zone_text(b) + t);
    if zoned(a.kind) {
        a_part_is_told(a.zone, b.zone, s, t);
    } else {
        assert(Seq::<u8>::empty() + s =~= s);
        assert(Seq::<u8>::empty() + t =~= t);
    }
    if counted(a.kind) {
        ends(a.children.len() as u64, b.children.len() as u64, p + x, q + y);
    } else {
        assert(Seq::<u8>::empty() + (p + x) =~= p + x);
        assert(Seq::<u8>::empty() + (q + y) =~= q + y);
    }
    assert(a.children.len() == b.children.len());
    children_are_told(a, b, a.children.len() as int, x, y);
    if a.kind is RunEnds {
        assert(same_child(a.kind, a.children[0], b.children[0]));
        assert(same_field(a.children[0], b.children[0]));
        assert(same_type(a.children[0], b.children[0]));
    }
    assert(a.kind == b.kind);
}

#[verifier::spinoff_prover]
pub proof fn a_field_is_told(a: ColumnTree<'_>, b: ColumnTree<'_>, x: Seq<u8>, y: Seq<u8>)
    requires well(a), well(b), field_text(a) + x == field_text(b) + y,
    ensures same_field(a, b), x == y,
    decreases a, 2int, 0int,
{
    let (p, q) = (type_text(a) + (meta_text(a) + x), type_text(b) + (meta_text(b) + y));
    assert(field_text(a) + x =~= named(a.name) + (seq![flag(a.nullable)] + p));
    assert(field_text(b) + y =~= named(b.name) + (seq![flag(b.nullable)] + q));
    a_part_is_told(a.name, b.name, seq![flag(a.nullable)] + p, seq![flag(b.nullable)] + q);
    heads(seq![flag(a.nullable)], seq![flag(b.nullable)], p, q);
    assert(seq![flag(a.nullable)][0] == seq![flag(b.nullable)][0]);
    a_type_is_told(a, b, meta_text(a) + x, meta_text(b) + y);
    metadata_is_told(a, b, x, y);
}

/// SCHEMA-TEXT-1: two schemas with one text are the same schema: the same metadata, and the same columns in the same order,
/// at every depth.
pub proof fn a_text_tells_its_schema(a: ColumnTree<'_>, b: ColumnTree<'_>)
    requires a.kind is Struct, b.kind is Struct, well(a), well(b), schema_bytes(a) == schema_bytes(b),
    ensures same_type(a, b), same_pairs(a, b),
{
    reveal(well);
    let none = Seq::<u8>::empty();
    let (p, q) = (children_text(a, a.children.len() as int), children_text(b, b.children.len() as int));
    let (s, t) = (bytes(a.children.len() as u64), bytes(b.children.len() as u64));
    assert(schema_bytes(a) =~= meta_text(a) + (s + p));
    assert(schema_bytes(b) =~= meta_text(b) + (t + q));
    metadata_is_told(a, b, s + p, t + q);
    ends(a.children.len() as u64, b.children.len() as u64, p, q);
    assert(p + none =~= p);
    assert(q + none =~= q);
    children_are_told(a, b, a.children.len() as int, none, none);
}

}
