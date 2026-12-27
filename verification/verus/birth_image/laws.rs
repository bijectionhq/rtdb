// What a genesis header, a child's root and a verifier rely on: the bytes that a birth signs say that birth and no other.

use crate::{birth::*, birth_image::*, coord::{DatabaseId, WriterEpoch}, statement::*};
use vstd::prelude::*;

verus! {

/// Two births say the same.
pub open spec fn alike(one: Birth, other: Birth) -> bool {
    match (one, other) {
        (Birth::Created { database: a, writer_epoch: b, lineage_policy: c, terms: d },
            Birth::Created { database: w, writer_epoch: x, lineage_policy: y, terms: z }) => {
            &&& a == w && b.0 == x.0 && (c is Immutable) == (y is Immutable)
            &&& d.statement.view() == z.statement.view() && d.audience.view() == z.audience.view()
        },
        (Birth::Forked(a), Birth::Forked(b)) => {
            &&& exists|child: DatabaseId| #[trigger] a.bears(child) && b.bears(child)
            &&& a.signs().statement.view() == b.signs().statement.view()
            &&& a.signs().audience.view() == b.signs().audience.view()
            &&& (a.import() is Some) == (b.import() is Some)
            &&& a.import() is Some ==> a.import()->0.identity().0 == b.import()->0.identity().0
        },
        _ => false,
    }
}

proof fn one_point(one: ForkPoint, other: ForkPoint, fields: PointFields)
    requires point_said(one, fields), point_said(other, fields),
    ensures one == other,
{
    assert(one.cut.basis.database.0 =~= other.cut.basis.database.0);
    if one.filter is Some { assert(one.filter->Some_0.0 =~= other.filter->Some_0.0); }
}

proof fn one_origin(one: ForkOrigin, other: ForkOrigin, fields: OriginFields)
    requires origin_said(one, fields), origin_said(other, fields),
    ensures one == other,
{
    match (one, other, fields) {
        (ForkOrigin::Branch { from: a }, ForkOrigin::Branch { from: b }, OriginFields::Branch(point)) => one_point(a, b, point),
        (ForkOrigin::SucceedsLoss { lost: a, start: x }, ForkOrigin::SucceedsLoss { lost: b, start: y }, OriginFields::Loss((_, at, _))) => {
            assert(a.0 =~= b.0);
            if let (LossStart::At(p), LossStart::At(q), Some(point)) = (x, y, at) { one_point(p, q, point); }
        },
        _ => {},
    }
}

// LAW: one image is of one birth. So a signature over a genesis header signs one database, one origin and one audience.
proof fn no_two_births_share_their_bytes(one: Birth, other: Birth, bytes: Seq<u8>)
    requires imaged(one, bytes), imaged(other, bytes),
    ensures
        alike(one, other),
        one matches Birth::Forked(fork) ==> forall|origin: ForkOrigin|
            #[trigger] fork.comes_from(origin) ==> (other matches Birth::Forked(twin) && twin.comes_from(origin)),
{
    let a = choose|record: BirthRecord| #[trigger] said(one, record.fields()) && bytes == record.image();
    let b = choose|record: BirthRecord| #[trigger] said(other, record.fields()) && bytes == record.image();
    BirthRecord::injective(a, b);
    match (one, other, a.fields()) {
        (Birth::Created { database: x, .. }, Birth::Created { database: y, .. }, _) => { assert(x.0 =~= y.0); },
        (Birth::Forked(x), Birth::Forked(y), BirthFields::Forked { child, origin, .. }) => {
            let (p, q) = (
                choose|named: DatabaseId| #[trigger] x.bears(named) && named.0@ == child,
                choose|named: DatabaseId| #[trigger] y.bears(named) && named.0@ == child,
            );
            assert(p.0 =~= q.0);
            let (from, twin) = (
                choose|from: ForkOrigin| #[trigger] x.comes_from(from) && origin_said(from, origin),
                choose|from: ForkOrigin| #[trigger] y.comes_from(from) && origin_said(from, origin),
            );
            one_origin(from, twin, origin);
            assert forall|named: ForkOrigin| #[trigger] x.comes_from(named) implies y.comes_from(named) by {
                x.comes_from_one(named, from);
            }
        },
        _ => {},
    }
}

// LAW: one birth has one image, so whoever writes it again has the bytes that were signed.
proof fn a_birth_has_one_image(birth: Birth, one: Seq<u8>, other: Seq<u8>)
    requires imaged(birth, one), imaged(birth, other),
    ensures one == other,
{
    let a = choose|record: BirthRecord| #[trigger] said(birth, record.fields()) && one == record.image();
    let b = choose|record: BirthRecord| #[trigger] said(birth, record.fields()) && other == record.image();
    if let (Birth::Forked(fork), BirthFields::Forked { child: c, origin: x, .. }, BirthFields::Forked { child: d, origin: y, .. })
        = (birth, a.fields(), b.fields()) {
        fork.bears_one(
            choose|named: DatabaseId| #[trigger] fork.bears(named) && named.0@ == c,
            choose|named: DatabaseId| #[trigger] fork.bears(named) && named.0@ == d,
        );
        fork.comes_from_one(
            choose|from: ForkOrigin| #[trigger] fork.comes_from(from) && origin_said(from, x),
            choose|from: ForkOrigin| #[trigger] fork.comes_from(from) && origin_said(from, y),
        );
    }
    assert(a.fields() == b.fields());
    BirthRecord::one_image(a, b);
}

/// What a fork that its constructor made signs is admitted.
proof fn a_made_fork_is_admitted(fork: ForkedBirth, child: DatabaseId, origin: ForkOrigin, fields: BirthFields)
    requires
        said(Birth::Forked(fork), fields), fork.bears(child), fork.comes_from(origin), fork.import() is None,
        !origin.continues(child), !unset(fork.signs().statement.view()),
    ensures fields.admitted(),
{
    continues_by_name(origin, child);
    if let BirthFields::Forked { child: named, origin: from, .. } = fields {
        fork.bears_one(child, choose|other: DatabaseId| #[trigger] fork.bears(other) && other.0@ == named);
        fork.comes_from_one(origin, choose|other: ForkOrigin| #[trigger] fork.comes_from(other) && origin_said(other, from));
    }
}

// LAW: a fork that was signed reads back as a fork of the same child, with the same terms.
fn a_signed_fork_reads_back(child: DatabaseId, origin: ForkOrigin, statement: [u8; 32], audience: AudienceDigest) {
    let Some(statement) = BirthStatement::new(statement) else { return; };
    let terms = BirthTerms { statement, audience };
    let Ok(fork) = ForkedBirth::new(child, origin, terms) else { return; };
    let bytes = Birth::Forked(fork).canonical_bytes();
    proof {
        let record = choose|record: BirthRecord| #[trigger] said(Birth::Forked(fork), record.fields()) && bytes@ == record.image();
        a_made_fork_is_admitted(fork, child, origin, record.fields());
    }
    let read = Birth::from_canonical_bytes(bytes.as_slice());
    assert(read is Ok);
    proof {
        no_two_births_share_their_bytes(Birth::Forked(fork), read->Ok_0, bytes@);
        assert(alike(Birth::Forked(fork), read->Ok_0));
    }
}

// LAW: a database that was created reads back as itself.
fn a_created_database_reads_back(database: DatabaseId, writer_epoch: WriterEpoch, lineage_policy: LineagePolicy, statement: [u8; 32], audience: AudienceDigest) {
    let Some(statement) = BirthStatement::new(statement) else { return; };
    let birth = Birth::Created { database, writer_epoch, lineage_policy, terms: BirthTerms { statement, audience } };
    let bytes = birth.canonical_bytes();
    let read = Birth::from_canonical_bytes(bytes.as_slice());
    proof {
        let record = choose|record: BirthRecord| #[trigger] said(birth, record.fields()) && bytes@ == record.image();
        assert(record.fields().admitted());
        assert(read is Ok);
        no_two_births_share_their_bytes(birth, read->Ok_0, bytes@);
    }
    assert(read matches Ok(Birth::Created { database: named, .. }) && named == database);
}

}
