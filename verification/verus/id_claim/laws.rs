//! Births and imports that want one id, over every order of their steps. Any of them can stop after any step, because nothing
//! says that it takes another one, and an act without an answer may have landed.
//!
//! The steps are the ones that production takes: [`ClaimRun`] for a birth and [`ImportRun`] for an import. What each act does to
//! the registers is stated here, and that the adapters do that is read. The attempts of one birth share its record, and those of
//! one import share its claim. Two different births never get past one record. A prepared fork that Control attaches is no
//! import, though it reserves a route the same way.

use crate::{claim_run, claim_run::ClaimRun, contract::Next, import_run, import_run::{ImportRun, Why}};
use vstd::prelude::*;

verus! {

pub type BirthTold = claim_run::Told<(), ()>;
pub type BirthTurn = claim_run::Turn<(), ()>;
pub type ImportTold = import_run::Told<(), (), (), (), ()>;
pub type ImportTurn = import_run::Turn<(), (), (), (), ()>;

pub ghost enum Route { Free, Import, Published, Named }
pub ghost enum Record { Nobody, Birth, Import }
pub ghost enum Claim { Nobody, Open, Vouched, Back }
/// Where the import record of the source leads: nowhere yet, to this id or to another one.
pub ghost enum Source { Nobody, Here, There }

/// The registers that decide about the id.
pub ghost struct Shared {
    pub route: Route,
    pub record: Record,
    pub claim: Claim,
    pub source: Source,
    /// The head slot is fenced, so nothing is ever born under the id.
    pub fenced: bool,
}

/// One attempt to bear a database under the id, or to fence the id of a birth that does not come. Both take the id by the steps
/// of a birth.
pub ghost enum Birth {
    Idle,
    Runs(claim_run::Stage<()>),
    /// The caller reads whose record stands.
    Compares,
    /// It writes in storage from here on.
    Goes,
    Over,
}

/// One attempt to import the source under the id.
pub ghost enum Import {
    Idle,
    Runs(import_run::Stage<()>),
    Over,
}

pub ghost struct World {
    pub shared: Shared,
    pub births: spec_fn(nat) -> Birth,
    pub imports: spec_fn(nat) -> Import,
}

pub open spec fn put<A>(all: spec_fn(nat) -> A, n: nat, one: A) -> spec_fn(nat) -> A {
    |m: nat| if m == n { one } else { all(m) }
}

// What a birth does.

pub open spec fn birth_after(turn: BirthTurn) -> Birth {
    match turn {
        Next::Ask(_, run) => Birth::Runs(run.stage),
        Next::Done(Ok(claim_run::End::Recorded(_))) => Birth::Goes,
        Next::Done(Ok(claim_run::End::Stands)) => Birth::Compares,
        Next::Done(Err(_)) => Birth::Over,
    }
}

pub open spec fn birth_does(shared: Shared, stage: claim_run::Stage<()>) -> Shared {
    if stage is Writing && shared.record is Nobody { Shared { record: Record::Birth, ..shared } } else { shared }
}

/// `told` is a true answer over the registers as they stand.
pub open spec fn birth_hears(shared: Shared, stage: claim_run::Stage<()>, told: BirthTold) -> bool {
    match (stage, told) {
        (_, claim_run::Told::Failed(_)) => true,
        (claim_run::Stage::Looking | claim_run::Stage::Routing { .. }, claim_run::Told::Held(held)) => held == (shared.route is Import),
        (claim_run::Stage::Writing, claim_run::Told::Wrote(_)) => shared.record is Nobody,
        (claim_run::Stage::Writing, claim_run::Told::Stood) => !(shared.record is Nobody),
        (claim_run::Stage::Reading, claim_run::Told::Kept { stands, .. }) => stands ==> shared.record is Birth,
        _ => false,
    }
}

pub open spec fn birth_moves(w: World, n: nat, told: BirthTold, landed: bool) -> World
    recommends (w.births)(n) is Runs,
{
    let stage = (w.births)(n)->Runs_0;
    World {
        shared: if told is Failed && !landed { w.shared } else { birth_does(w.shared, stage) },
        births: put(w.births, n, birth_after(ClaimRun { stage }.follows(told))),
        ..w
    }
}

// What an import does until its database is born.

pub open spec fn import_after(turn: ImportTurn) -> Import {
    match turn {
        Next::Ask(_, run) => Import::Runs(run.stage),
        Next::Done(_) => Import::Over,
    }
}

pub open spec fn import_does(shared: Shared, stage: import_run::Stage<()>) -> Shared {
    match stage {
        import_run::Stage::Taking => if shared.claim is Nobody { Shared { claim: Claim::Open, ..shared } } else { shared },
        import_run::Stage::Reserving => if shared.route is Free { Shared { route: Route::Import, ..shared } } else { shared },
        import_run::Stage::Vouching => if shared.claim is Open { Shared { claim: Claim::Vouched, ..shared } } else { shared },
        import_run::Stage::Giving(why) =>
            if shared.claim is Open || (shared.claim is Vouched && why is Elsewhere && shared.source is There) {
                Shared { claim: Claim::Back, ..shared }
            } else {
                shared
            },
        import_run::Stage::Releasing(_) => if shared.route is Import { Shared { route: Route::Free, ..shared } } else { shared },
        import_run::Stage::Binding => if shared.source is Nobody { Shared { source: Source::Here, ..shared } } else { shared },
        _ => shared,
    }
}

pub open spec fn import_hears(shared: Shared, stage: import_run::Stage<()>, told: ImportTold) -> bool {
    match (stage, told) {
        (_, import_run::Told::Failed(_)) => true,
        (import_run::Stage::Looking | import_run::Stage::Binding, import_run::Told::Found(found)) =>
            found is Elsewhere ==> shared.source is There,
        (import_run::Stage::Checking, import_run::Told::Free(_)) => true,
        (import_run::Stage::Taking, import_run::Told::Taken(_)) => !(shared.claim is Back),
        (import_run::Stage::Taking, import_run::Told::OtherSource) => true,
        (import_run::Stage::Taking | import_run::Stage::Vouching, import_run::Told::TakenBack) => shared.claim is Back,
        (import_run::Stage::Reserving, import_run::Told::Reserved(_)) => !(shared.route is Named),
        (import_run::Stage::Vetting, import_run::Told::Vetted { free, .. }) => free ==> shared.record is Nobody && !shared.fenced,
        (import_run::Stage::Vouching, import_run::Told::Vouched) => shared.claim is Open || shared.claim is Vouched,
        (import_run::Stage::Giving(_), import_run::Told::Given(how)) =>
            how is Back ==> import_does(shared, stage).claim is Back,
        (import_run::Stage::Releasing(_), import_run::Told::Released) => true,
        (import_run::Stage::Bearing, import_run::Told::Born { .. }) => true,
        (import_run::Stage::Doubting(_), import_run::Told::Found(_)) => true,
        (import_run::Stage::Settling, import_run::Told::Settled(_)) => true,
        _ => false,
    }
}

pub open spec fn import_moves(w: World, i: nat, told: ImportTold, landed: bool) -> World
    recommends (w.imports)(i) is Runs,
{
    let stage = (w.imports)(i)->Runs_0;
    World {
        shared: if told is Failed && !landed { w.shared } else { import_does(w.shared, stage) },
        imports: put(w.imports, i, import_after(ImportRun { stage }.follows(told))),
        ..w
    }
}

// What holds after every step.

/// The birth looked at the route after its record stood, and did not yet read the record again.
pub open spec fn passed(birth: Birth) -> bool {
    birth is Compares || (birth matches Birth::Runs(stage) && stage is Reading)
}

/// The birth does not write in storage, and will not: it found the database that the import published.
pub open spec fn quiet(shared: Shared, birth: Birth) -> bool {
    !(birth is Goes) && (passed(birth) ==> shared.record is Import && shared.route is Published)
}

/// No birth writes in storage or fences the id, and none will over the record that stands.
pub open spec fn clear(w: World) -> bool {
    forall|n: nat| quiet(w.shared, #[trigger] (w.births)(n))
}

pub open spec fn held(shared: Shared) -> bool { shared.route is Import || shared.route is Published }

pub open spec fn birth_stands(shared: Shared, birth: Birth) -> bool {
    &&& birth is Goes ==> shared.record is Birth
    &&& passed(birth) ==> !(shared.record is Nobody)
    &&& (birth matches Birth::Runs(stage) && stage is Routing) ==> {
        ||| !(shared.record is Nobody)
        ||| shared.source is Here && shared.route is Import
    }
}

pub open spec fn import_stands(w: World, import: Import) -> bool {
    match import {
        Import::Runs(import_run::Stage::Vetting) => w.shared.claim is Back || held(w.shared),
        Import::Runs(import_run::Stage::Vouching) =>
            w.shared.claim is Back || (held(w.shared) && clear(w) && !w.shared.fenced),
        Import::Runs(import_run::Stage::Binding) => w.shared.claim is Vouched || w.shared.source is There,
        Import::Runs(import_run::Stage::Releasing(_)) => w.shared.claim is Back,
        _ => true,
    }
}

pub open spec fn sound(w: World) -> bool {
    &&& w.shared.source is Here ==> w.shared.claim is Vouched
    &&& w.shared.claim is Vouched ==> held(w.shared) && clear(w) && !w.shared.fenced
    &&& w.shared.route is Published ==> w.shared.record is Import
    &&& w.shared.record is Import ==> w.shared.source is Here
    &&& forall|n: nat| birth_stands(w.shared, #[trigger] (w.births)(n))
    &&& forall|i: nat| import_stands(w, #[trigger] (w.imports)(i))
}

pub open spec fn begins(w: World) -> bool {
    &&& w.shared == Shared {
        route: Route::Free, record: Record::Nobody, claim: Claim::Nobody, source: Source::Nobody, fenced: false,
    }
    &&& forall|n: nat| (#[trigger] (w.births)(n)) is Idle
    &&& forall|i: nat| (#[trigger] (w.imports)(i)) is Idle
}

/// Nothing holds an id that nobody asked for.
proof fn an_unused_id_is_sound(w: World)
    requires begins(w),
    ensures sound(w),
{
}

/// **At most one of a birth and an import has the id.** An import bears a database only once the source leads to the id
/// (`import_run`), and a birth writes in storage only once it goes on. Nobody fences the id of an import that has it.
proof fn one_of_them_has_the_id(w: World, n: nat)
    requires sound(w),
    ensures
        !(w.shared.source is Here && (w.births)(n) is Goes),
        !(w.shared.source is Here && w.shared.fenced),
{
    if w.shared.source is Here { assert(quiet(w.shared, (w.births)(n))); }
}

/// A birth begins with the look that production begins with.
proof fn a_birth_that_begins_keeps_it(w: World, n: nat, turn: BirthTurn)
    requires
        sound(w),
        (w.births)(n) is Idle,
        turn == claim_run::next::<(), ()>(claim_run::Act::Look, claim_run::Stage::Looking),
    ensures sound(World { births: put(w.births, n, birth_after(turn)), ..w }),
{
    let next = World { births: put(w.births, n, birth_after(turn)), ..w };
    assert(clear(w) ==> clear(next));
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

proof fn an_import_that_begins_keeps_it(w: World, i: nat, turn: ImportTurn)
    requires
        sound(w),
        (w.imports)(i) is Idle,
        turn == import_run::next::<(), (), (), (), ()>(import_run::Act::Look, import_run::Stage::Looking),
    ensures sound(World { imports: put(w.imports, i, import_after(turn)), ..w }),
{
    let next = World { imports: put(w.imports, i, import_after(turn)), ..w };
    assert(clear(w) ==> clear(next));
    assert forall|j: nat| import_stands(next, #[trigger] (next.imports)(j)) by {
        assert(import_stands(w, (w.imports)(j)));
    }
}

/// **A birth that takes a step leaves the id with one owner**, whatever it hears.
proof fn a_step_of_a_birth_keeps_it(w: World, n: nat, told: BirthTold, landed: bool)
    requires
        sound(w),
        (w.births)(n) is Runs,
        birth_hears(w.shared, (w.births)(n)->Runs_0, told),
    ensures sound(birth_moves(w, n, told, landed)),
{
    let next = birth_moves(w, n, told, landed);
    assert(birth_stands(w.shared, (w.births)(n)));
    assert forall|m: nat| birth_stands(next.shared, #[trigger] (next.births)(m)) by {
        assert(birth_stands(w.shared, (w.births)(m)));
    }
    assert(clear(w) && held(w.shared) ==> clear(next)) by {
        if clear(w) && held(w.shared) {
            assert forall|m: nat| quiet(next.shared, #[trigger] (next.births)(m)) by {
                assert(quiet(w.shared, (w.births)(m)));
                assert(birth_stands(w.shared, (w.births)(m)));
            }
        }
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// The caller of a birth goes on over a record that stood only if it is the record of the same birth.
proof fn a_birth_that_compares_keeps_it(w: World, n: nat, same: bool)
    requires
        sound(w),
        (w.births)(n) is Compares,
        same ==> w.shared.record is Birth,
    ensures sound(World { births: put(w.births, n, if same { Birth::Goes } else { Birth::Over }), ..w }),
{
    let next = World { births: put(w.births, n, if same { Birth::Goes } else { Birth::Over }), ..w };
    assert(birth_stands(w.shared, (w.births)(n)));
    assert forall|m: nat| birth_stands(next.shared, #[trigger] (next.births)(m)) by {
        assert(birth_stands(w.shared, (w.births)(m)));
    }
    assert(clear(w) ==> clear(next)) by {
        if clear(w) {
            assert(passed((w.births)(n)));
            assert(quiet(w.shared, (w.births)(n)));
            assert forall|m: nat| quiet(next.shared, #[trigger] (next.births)(m)) by {
                assert(quiet(w.shared, (w.births)(m)));
                assert(birth_stands(w.shared, (w.births)(m)));
            }
        }
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// **An import that takes a step leaves the id with one owner**, whatever it hears.
proof fn a_step_of_an_import_keeps_it(w: World, i: nat, told: ImportTold, landed: bool)
    requires
        sound(w),
        (w.imports)(i) is Runs,
        import_hears(w.shared, (w.imports)(i)->Runs_0, told),
    ensures sound(import_moves(w, i, told, landed)),
{
    let next = import_moves(w, i, told, landed);
    assert(import_stands(w, (w.imports)(i)));
    assert forall|n: nat| birth_stands(next.shared, #[trigger] (next.births)(n)) by {
        assert(birth_stands(w.shared, (w.births)(n)));
    }
    // No act of an import touches a birth or its record.
    assert(clear(w) ==> clear(next)) by {
        if clear(w) {
            assert forall|n: nat| quiet(next.shared, #[trigger] (next.births)(n)) by {
                assert(quiet(w.shared, (w.births)(n)));
            }
        }
    }
    // An id without a record has no birth that passed the route, so a free one stays clear.
    assert(w.shared.record is Nobody ==> clear(next)) by {
        if w.shared.record is Nobody {
            assert forall|n: nat| quiet(next.shared, #[trigger] (next.births)(n)) by {
                assert(birth_stands(w.shared, (w.births)(n)));
            }
        }
    }
    assert forall|j: nat| import_stands(next, #[trigger] (next.imports)(j)) by {
        assert(import_stands(w, (w.imports)(j)));
    }
}

// The registers change in five more ways.

/// **A fence keeps the id from no import that has it.** Whoever fences the id took it like a birth: a record stood, and after
/// that no import held the route. Where a database was published meanwhile, its head stands and the fence finds the slot taken.
/// The fence of an import's own timer is no such step. It comes once the images have ended, and no attempt bears the database
/// any more (`import_end`).
proof fn a_fence_keeps_it(w: World, n: nat)
    requires
        sound(w),
        (w.births)(n) is Goes || (w.births)(n) is Compares,
    ensures sound(World {
        shared: Shared { fenced: w.shared.fenced || !(w.shared.route is Published), ..w.shared },
        births: put(w.births, n, Birth::Over),
        ..w
    }),
{
    let next = World {
        shared: Shared { fenced: w.shared.fenced || !(w.shared.route is Published), ..w.shared },
        births: put(w.births, n, Birth::Over),
        ..w
    };
    if clear(w) {
        assert(quiet(w.shared, (w.births)(n)));
        assert forall|m: nat| quiet(next.shared, #[trigger] (next.births)(m)) by {
            assert(quiet(w.shared, (w.births)(m)));
        }
    }
    assert forall|m: nat| birth_stands(next.shared, #[trigger] (next.births)(m)) by {
        assert(birth_stands(w.shared, (w.births)(m)));
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// A birth that has the id publishes its route.
proof fn a_named_birth_keeps_it(w: World, n: nat)
    requires
        sound(w),
        (w.births)(n) is Goes,
        w.shared.route is Free,
    ensures sound(World { shared: Shared { route: Route::Named, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { route: Route::Named, ..w.shared }, ..w };
    assert forall|m: nat| birth_stands(next.shared, #[trigger] (next.births)(m)) by {
        assert(birth_stands(w.shared, (w.births)(m)));
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// The import that has the id removes the record of a birth that lost it, and writes its own.
proof fn an_import_that_takes_the_record_keeps_it(w: World, record: Record)
    requires
        sound(w),
        w.shared.source is Here,
        !(w.shared.record is Import),
        record is Import || record is Nobody,
    ensures sound(World { shared: Shared { record, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { record, ..w.shared }, ..w };
    assert(clear(w));
    assert forall|n: nat| birth_stands(next.shared, #[trigger] (next.births)(n))
        && !((next.births)(n) is Goes) && !passed((next.births)(n)) by {
        assert(birth_stands(w.shared, (w.births)(n)));
        assert(quiet(w.shared, (w.births)(n)));
    }
    assert(clear(next)) by {
        assert forall|n: nat| quiet(next.shared, #[trigger] (next.births)(n)) by {
            assert(birth_stands(next.shared, (next.births)(n)));
        }
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// The import publishes its database over its own record.
proof fn an_import_that_publishes_keeps_it(w: World)
    requires
        sound(w),
        w.shared.route is Import,
        w.shared.record is Import,
    ensures sound(World { shared: Shared { route: Route::Published, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { route: Route::Published, ..w.shared }, ..w };
    assert(clear(w));
    assert forall|n: nat| birth_stands(next.shared, #[trigger] (next.births)(n)) by {
        assert(birth_stands(w.shared, (w.births)(n)));
    }
    assert(clear(next)) by {
        assert forall|n: nat| quiet(next.shared, #[trigger] (next.births)(n)) by {
            assert(quiet(w.shared, (w.births)(n)));
        }
    }
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// The timer of a birth removes its record once no attempt of it runs any more. That none does is an assumption here.
/// Production bounds it by time. An attempt stops `BIRTH_IN_FLIGHT` before `BIRTH_BOUND` (`node_heads::BIRTH_ATTEMPT`), no request
/// of it lives longer than `BIRTH_IN_FLIGHT`, and the timer, armed before the first write, fires after `BIRTH_BOUND`. It rests on
/// clocks that run at nearly the same rate. In one pool the turn of the id orders the two as well.
proof fn a_birth_that_ended_keeps_it(w: World)
    requires
        sound(w),
        w.shared.record is Birth,
        forall|n: nat| (#[trigger] (w.births)(n)) is Idle || (w.births)(n) is Over,
    ensures sound(World { shared: Shared { record: Record::Nobody, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { record: Record::Nobody, ..w.shared }, ..w };
    assert(clear(next));
    assert forall|i: nat| import_stands(next, #[trigger] (next.imports)(i)) by {
        assert(import_stands(w, (w.imports)(i)));
    }
}

/// **Both can give way.** The birth wrote its record, the import reserved the route, and each saw the other. Neither has the
/// id then, and nothing of either is in storage.
proof fn both_can_give_way(w: World, n: nat, i: nat)
    requires
        sound(w),
        w.shared.route is Import,
        w.shared.record is Birth,
        w.shared.claim is Open,
        w.shared.source is Nobody,
        (w.births)(n) == Birth::Runs(claim_run::Stage::Routing { wrote: Some(()) }),
        (w.imports)(i) == Import::Runs(import_run::Stage::<()>::Vetting),
    ensures ({
        let refused = birth_moves(w, n, claim_run::Told::Held(true), true);
        let gave = import_moves(refused, i, import_run::Told::Vetted { claim: (), free: false }, true);
        &&& (refused.births)(n) is Over
        &&& (gave.imports)(i) == Import::Runs(import_run::Stage::<()>::Giving(Why::Used))
        &&& gave.shared.source is Nobody
    }),
{
}

}
