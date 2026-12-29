//! End-to-end protection for the full root walk. A target key can be
//! named by several references. Every matching reference must yield an
//! equal key on successful opening. No injectivity assumption is needed.

use crate::{
    catalog_candidates::{self, member},
    comparison::same,
    schedule,
    tasks::{self, Task, TopDependencies},
};
use std::collections::BTreeSet;
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::btree_set_inv};

verus! {
type Link<P> = spec_fn(bool, P, P) -> bool;
type Hit<P> = spec_fn(P) -> bool;

spec fn points<P>(node: (Task, P), child: (Task, P), links: Link<P>) -> bool {
    links(node.0 is Census, node.1, child.1) &&
        (node.0 is Census || node.0 == Task::Table) && child.0 == tasks::child(node.0)
}

// Arbitrary finite paths, including zero edges at the target. No
// assumption about a tree, lack of sharing or termination is used.
spec fn leads<P>(node: (Task, P), depth: nat, links: Link<P>, hit: Hit<P>) -> bool
    decreases depth,
{
    hit(node.1) || (depth > 0 && exists|child: (Task, P)|
        #[trigger] points(node, child, links) && leads(child, (depth - 1) as nat, links, hit))
}

spec fn owed<P>(todo: Seq<(Task, P)>, links: Link<P>, hit: Hit<P>) -> bool {
    exists|node: (Task, P), depth: nat|
        todo.contains(node) && #[trigger] leads(node, depth, links, hit)
}

spec fn below<P>(todo: Seq<(Task, P)>) -> bool {
    forall|node: (Task, P)| #[trigger] todo.contains(node) ==> node.0 != Task::Top
}

spec fn expands<P>(
    earlier: Seq<(Task, P)>, node: (Task, P), next: Seq<(Task, P)>, links: Link<P>,
) -> bool {
    (forall|job: (Task, P)| #[trigger] earlier.contains(job) ==> next.contains(job)) &&
    (forall|job: (Task, P)| #[trigger] points(node, job, links) ==> next.contains(job))
}

proof fn transfer<P>(
    earlier: Seq<(Task, P)>, node: (Task, P), next: Seq<(Task, P)>, links: Link<P>, hit: Hit<P>,
)
    requires
        owed(earlier.push(node), links, hit), expands(earlier, node, next, links), !hit(node.1),
    ensures owed(next, links, hit),
{
    let (job, depth) = choose|job: (Task, P), depth: nat|
        earlier.push(node).contains(job) && #[trigger] leads(job, depth, links, hit);
    assert(leads(job, depth, links, hit));
    if node == job {
        assert(leads(node, depth, links, hit));
        reveal_with_fuel(leads, 2);
        assert(depth > 0);
        assert(exists|child: (Task, P)| #[trigger] points(node, child, links) &&
            leads(child, (depth - 1) as nat, links, hit));
        let child = choose|child: (Task, P)|
            #[trigger] points(node, child, links) && leads(child, (depth - 1) as nat, links, hit);
        assert(points(node, child, links));
        assert(leads(child, (depth - 1) as nat, links, hit));
        assert(next.contains(child));
        assert(owed(next, links, hit));
    } else {
        let i = earlier.push(node).lemma_contains_to_index(job);
        assert(earlier[i] == job);
        assert(earlier.contains(job));
        assert(next.contains(job));
        assert(owed(next, links, hit));
    }
}

// The proof uses the publication projection for every direct edge,
// independently of how the scheduler orders roles on its stack.
proof fn initial<P>(d: &TopDependencies<P>, links: Link<P>, hit: Hit<P>)
    ensures
        below(d.pending(true)),
        forall|p: P| #[trigger] d.direct().contains(p) && hit(p) ==> owed(d.pending(true), links, hit),
{
    assert forall|node: (Task, P)| #[trigger] d.pending(true).contains(node) implies
        node.0 != Task::Top by {
        schedule::placement(d, true, node.0, node.1);
    }
    assert forall|p: P| #[trigger] d.direct().contains(p) && hit(p) implies
        owed(d.pending(true), links, hit) by {
        schedule::published(d, true, p);
        assert(leads((Task::Table, p), 0, links, hit));
        assert(leads((Task::Page, p), 0, links, hit));
        assert(leads((Task::Census(tasks::KEY_BYTES), p), 0, links, hit));
    }
}

// The root-side predicate is defined entirely by publication fields.
// A nonempty path can continue only through a table or census page.
spec fn protected<P>(d: &TopDependencies<P>, links: Link<P>, hit: Hit<P>) -> bool {
    (exists|p: P| #[trigger] d.direct().contains(p) && hit(p)) ||
    (exists|p: P, depth: nat| d.tables@.contains(p) &&
        #[trigger] leads((Task::Table, p), depth, links, hit)) ||
    (exists|p: P, depth: nat| d.census == Some(p) &&
        #[trigger] leads((Task::Census(tasks::KEY_BYTES), p), depth, links, hit))
}

proof fn projection<P>(d: &TopDependencies<P>, links: Link<P>, hit: Hit<P>)
    ensures protected(d, links, hit) == owed(d.pending(true), links, hit),
{
    initial(d, links, hit);
    if exists|p: P, depth: nat| d.tables@.contains(p) &&
        #[trigger] leads((Task::Table, p), depth, links, hit) {
        let (p, depth) = choose|p: P, depth: nat| d.tables@.contains(p) &&
            #[trigger] leads((Task::Table, p), depth, links, hit);
        schedule::placement(d, true, Task::Table, p);
        assert(leads((Task::Table, p), depth, links, hit));
        assert(owed(d.pending(true), links, hit));
    }
    if exists|p: P, depth: nat| d.census == Some(p) &&
        #[trigger] leads((Task::Census(tasks::KEY_BYTES), p), depth, links, hit) {
        let (p, depth) = choose|p: P, depth: nat| d.census == Some(p) &&
            #[trigger] leads((Task::Census(tasks::KEY_BYTES), p), depth, links, hit);
        schedule::placement(d, true, Task::Census(tasks::KEY_BYTES), p);
        assert(leads((Task::Census(tasks::KEY_BYTES), p), depth, links, hit));
        assert(owed(d.pending(true), links, hit));
    }
    if owed(d.pending(true), links, hit) {
        let (node, depth) = choose|node: (Task, P), depth: nat|
            d.pending(true).contains(node) && #[trigger] leads(node, depth, links, hit);
        let p = node.1;
        schedule::placement(d, true, node.0, p);
        assert(leads(node, depth, links, hit));
        match node.0 {
            Task::Top => { assert(false); }
            Task::Page => {
                schedule::published(d, true, p);
                assert(d.direct().contains(p));
                reveal_with_fuel(leads, 2);
                assert(hit(p));
            }
            Task::Table => { assert(leads((Task::Table, p), depth, links, hit)); }
            Task::Census(_) => { assert(leads((Task::Census(tasks::KEY_BYTES), p), depth, links, hit)); }
        }
        assert(protected(d, links, hit));
    }
}

spec fn supplied<I, P>(node: (Task, P), rows: Seq<(I, P)>, links: Link<P>) -> bool {
    forall|p: P| #[trigger] links(node.0 is Census, node.1, p) ==>
        exists|i: int| 0 <= i < rows.len() && #[trigger] rows[i].1 == p
}

proof fn expanded<I, P>(
    earlier: Seq<(Task, P)>, node: (Task, P), rows: Seq<(I, P)>,
    next: Seq<(Task, P)>, links: Link<P>,
)
    requires
        below(earlier), supplied(node, rows, links),
        node.0 is Census || node.0 == Task::Table,
        next == earlier + rows.map_values(|row: (I, P)|
            (tasks::child(node.0), row.1)),
    ensures below(next), expands(earlier, node, next, links),
{
    broadcast use vstd::seq_lib::lemma_seq_concat_contains_all_elements;
    let kind = tasks::child(node.0);
    let more = rows.map_values(|row: (I, P)| (kind, row.1));
    assert forall|job: (Task, P)| #[trigger] next.contains(job) implies job.0 != Task::Top by {
        if more.contains(job) {
            let i = more.lemma_contains_to_index(job);
            assert(job.0 == kind);
        }
    }
    assert forall|job: (Task, P)| #[trigger] points(node, job, links) implies next.contains(job) by {
        let i = choose|i: int| 0 <= i < rows.len() && #[trigger] rows[i].1 == job.1;
        assert(more[i] == job);
        assert(more.contains(job));
    }
}

// The page source supplies all direct children when it returns a
// directory. Additional conservative references are allowed.
spec fn reader_contract<I, P, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>>(
    open_page: &R, links: Link<P>,
) -> bool {
    (forall|job: Task, p: P| (job is Census || job == Task::Table) ==>
        #[trigger] open_page.requires((job, p))) &&
    (forall|job: Task, p: P, rows: Vec<(I, P)>| (job is Census || job == Task::Table) &&
        #[trigger] open_page.ensures((job, p), Ok(rows)) ==> supplied((job, p), rows@, links))
}

// Count worst-case visits for a task of a given rank. Finite directories
// are bounded by a Vec length. Neither a well-formed graph nor a supplied
// visit bound is needed. This mathematical measure never runs in Rust.
#[verifier::opaque]
spec fn credits(rank: nat) -> nat
    decreases rank,
{
    if rank == 0 { 1 } else { 1 + (usize::MAX as nat) * credits((rank - 1) as nat) }
}

#[verifier::opaque]
spec fn effort<P>(pending: Seq<(Task, P)>) -> nat
    decreases pending.len(),
{
    if pending.len() == 0 { 0 }
    else { effort(pending.drop_last()) + credits(tasks::rank(pending.last().0) as nat) }
}

proof fn one<P>(pending: Seq<(Task, P)>, node: (Task, P))
    ensures effort(pending.push(node)) == effort(pending) + credits(tasks::rank(node.0) as nat),
{
    reveal(effort);
    assert(pending.push(node).drop_last() =~= pending);
    assert(pending.push(node).last() == node);
}

proof fn charged<P>(earlier: Seq<(Task, P)>, added: Seq<(Task, P)>, role: Task)
    requires forall|i: int| 0 <= i < added.len() ==> #[trigger] added[i].0 == role,
    ensures effort(earlier + added) == effort(earlier) + added.len() * credits(tasks::rank(role) as nat),
    decreases added.len(),
{
    if added.len() == 0 {
        assert(earlier + added =~= earlier);
    } else {
        let rest = added.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i].0 == role by {
            assert(rest[i] == added[i]);
        }
        charged(earlier, rest, role);
        let last = added.last();
        assert(last == added[added.len() - 1]);
        assert(earlier + added =~= (earlier + rest).push(last));
        one(earlier + rest, last);
        vstd::arithmetic::mul::lemma_mul_is_distributive_add_other_way(
            credits(tasks::rank(role) as nat) as int, rest.len() as int, 1);
    }
}

proof fn progress<I, P>(
    earlier: Seq<(Task, P)>, node: (Task, P), rows: Seq<(I, P)>, next: Seq<(Task, P)>,
)
    requires
        rows.len() <= usize::MAX, node.0 is Census || node.0 == Task::Table,
        rows.len() > 0 ==> tasks::rank(tasks::child(node.0)) < tasks::rank(node.0),
        next == earlier + rows.map_values(|row: (I, P)| (tasks::child(node.0), row.1)),
    ensures effort(next) < effort(earlier.push(node)),
{
    one(earlier, node);
    let kind = tasks::child(node.0);
    let added = rows.map_values(|row: (I, P)| (kind, row.1));
    assert forall|i: int| 0 <= i < added.len() implies #[trigger] added[i].0 == kind by {
        assert(added[i] == (kind, rows[i].1));
    }
    charged(earlier, added, kind);
    let rank = tasks::rank(node.0) as nat;
    assert(rank > 0);
    assert(credits(rank) == 1 + (usize::MAX as nat) * credits((rank - 1) as nat)) by { reveal(credits); }
    if rows.len() > 0 {
        assert(tasks::rank(kind) == rank - 1);
        vstd::arithmetic::mul::lemma_mul_inequality(
            rows.len() as int, usize::MAX as int, credits((rank - 1) as nat) as int);
    }
}

fn expand<I, P: Copy, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>>(
    pending: &mut Vec<(Task, P)>, node: (Task, P), open_page: &R,
    Ghost(links): Ghost<Link<P>>,
) -> (out: bool)
    requires
        below(old(pending)@), reader_contract(open_page, links), node.0 != Task::Top,
    ensures
        out ==> below(final(pending)@) && expands(old(pending)@, node, final(pending)@, links),
        out ==> effort(final(pending)@) < effort(old(pending)@.push(node)),
{
    match node.0 {
        Task::Page => {
            proof {
                one(old(pending)@, node);
                assert(credits(tasks::rank(node.0) as nat) == 1) by { reveal(credits); }
            }
            return true;
        }
        Task::Census(_) | Task::Table => {},
        Task::Top => unreachable!(),
    }
    let rows = match open_page(node.0, node.1) {
        Ok(rows) => rows,
        Err(_) => return false,
    };
    if !tasks::descend(pending, &rows, node.0) { return false; }
    proof {
        assert(open_page.ensures((node.0, node.1), Ok(rows)));
        expanded(old(pending)@, node, rows@, pending@, links);
        assert(rows@.len() == rows.len());
        progress(old(pending)@, node, rows@, pending@);
    }
    true
}

spec fn address_contract<P, K: Ord, E, A: Fn(P) -> Result<K, E>>(
    address: &A, target: &K, hit: Hit<P>,
) -> bool {
    (forall|p: P| #[trigger] address.requires((p,))) &&
    (forall|p: P, k: K| #[trigger] address.ensures((p,), Ok(k)) && hit(p) ==> same(*target, k))
}

// Failed fetches and failed key projections both flow through the
// production failure path. False closes the walk with no candidates.
fn visit<P: Copy, K: Ord, E, A: Fn(P) -> Result<K, E>>(
    keys: &mut BTreeSet<K>, p: P, opened: bool, address: &A, target: &K,
    Ghost(hit): Ghost<Hit<P>>,
) -> (more: bool)
    requires
        obeys_cmp::<K>(), btree_set_inv(old(keys)), address_contract(address, target, hit),
    ensures
        btree_set_inv(final(keys)), final(keys)@.len() <= old(keys)@.len(),
        more ==> opened,
        !more ==> final(keys)@.is_empty(),
        member(final(keys)@, *target) ==> member(old(keys)@, *target) && !hit(p),
{
    let key: Result<K, ()> = if opened {
        match address(p) { Ok(key) => Ok(key), Err(_) => Err(()) }
    } else { Err(()) };
    match catalog_candidates::protect(keys, key.as_ref()) {
        Ok(more) => more,
        Err(_) => false,
    }
}

// A caller may observe a finite prefix or run until exhaustion. Either
// way, each step spends one or more units of the initial task budget.
// A reachable candidate left over at a cut must have a path from a
// remaining task. No such path survives an exhausted stack.
fn prefix<
    P: Copy, K: Ord, I, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>,
    A: Fn(P) -> Result<K, E>,
>(
    root: P, d: &TopDependencies<P>, initial_keys: BTreeSet<K>, target: &K,
    open_page: &R, address: &A, limit: Option<usize>, Ghost(links): Ghost<Link<P>>, Ghost(hit): Ghost<Hit<P>>,
) -> (out: (BTreeSet<K>, Vec<(Task, P)>, Ghost<nat>))
    requires
        obeys_cmp::<K>(), btree_set_inv(&initial_keys),
        reader_contract(open_page, links), address_contract(address, target, hit),
    ensures
        btree_set_inv(&out.0), out.0@.len() <= initial_keys@.len(),
        out.2@ + effort(out.1@) <= effort(d.pending(true)),
        limit matches Some(max) ==> out.2@ <= max,
        out.1@.len() != 0 ==> (limit matches Some(max) && out.2@ == max),
        member(out.0@, *target) ==> member(initial_keys@, *target) && !hit(root)
            && (protected(d, links, hit) ==> owed(out.1@, links, hit)),
        out.1@.len() == 0 && member(out.0@, *target) ==>
            !protected(d, links, hit)
            && forall|p: P| #[trigger] d.direct().contains(p) ==> !hit(p),
{
    let mut keys = initial_keys;
    if !visit(&mut keys, root, true, address, target, Ghost(hit)) {
        assert(effort(Seq::<(Task, P)>::empty()) == 0) by { reveal(effort); }
        return (keys, Vec::new(), Ghost(0nat));
    }
    let mut pending = d.schedule(true);
    proof { initial(d, links, hit); projection(d, links, hit); }
    let ghost mut done = 0nat;
    let mut left = limit;
    while !pending.is_empty() && left != Some(0)
        invariant
            obeys_cmp::<K>(), reader_contract(open_page, links), address_contract(address, target, hit),
            btree_set_inv(&keys), keys@.len() <= initial_keys@.len(), below(pending@),
            done + effort(pending@) <= effort(d.pending(true)),
            match limit {
                Some(max) => left matches Some(n) && done + n == max,
                None => left.is_none(),
            },
            member(keys@, *target) ==> member(initial_keys@, *target) && !hit(root)
                && (protected(d, links, hit) ==> owed(pending@, links, hit)),
        decreases effort(pending@),
    {
        let ghost prior = pending@;
        let ghost before = keys@;
        let node = pending.pop().unwrap();
        let ghost earlier = pending@;
        proof {
            assert(prior =~= earlier.push(node));
            one(earlier, node);
            assert(credits(tasks::rank(node.0) as nat) > 0) by { reveal(credits); }
            assert(prior.contains(node));
            assert forall|job: (Task, P)| #[trigger] earlier.contains(job) implies
                job.0 != Task::Top by {
                let i = earlier.lemma_contains_to_index(job);
                assert(prior[i] == job);
                assert(prior.contains(job));
            }
        }
        let opened = expand(&mut pending, node, open_page, Ghost(links));
        if let Some(n) = left { left = Some(n - 1); }
        proof { done = done + 1; }
        if !visit(&mut keys, node.1, opened, address, target, Ghost(hit)) {
            assert(effort(Seq::<(Task, P)>::empty()) == 0) by { reveal(effort); }
            return (keys, Vec::new(), Ghost(done));
        }
        proof {
            if member(keys@, *target) && protected(d, links, hit) {
                assert(member(before, *target));
                transfer(earlier, node, pending@, links, hit);
            }
        }
    }
    proof {
        if pending@.len() == 0 {
            assert(!owed(pending@, links, hit));
            initial(d, links, hit);
        }
    }
    (keys, pending, Ghost(done))
}


type Tops<P> = spec_fn(P) -> TopDependencies<P>;

// Charge a top lookup plus its entire worklist for each live root.
#[verifier::opaque]
spec fn budget<P>(roots: Seq<P>, tops: Tops<P>) -> nat
    decreases roots.len(),
{
    if roots.len() == 0 { 0 }
    else { budget(roots.drop_last(), tops) + 1 + effort(tops(roots.last()).pending(true)) }
}

proof fn next_root<P>(roots: Seq<P>, index: int, tops: Tops<P>)
    requires 0 <= index < roots.len(),
    ensures budget(roots.take(index + 1), tops) ==
        budget(roots.take(index), tops) + 1 + effort(tops(roots[index]).pending(true)),
{
    reveal(budget);
    let next = roots.take(index + 1);
    assert(next.drop_last() =~= roots.take(index));
    assert(next.last() == roots[index]);
}

spec fn top_contract<P, E, T: Fn(P) -> Result<TopDependencies<P>, E>>(
    open_top: &T, tops: Tops<P>,
) -> bool {
    (forall|p: P| #[trigger] open_top.requires((p,))) &&
    (forall|p: P, d: TopDependencies<P>| #[trigger] open_top.ensures((p,), Ok(d)) ==> tops(p) == d)
}

// The address context travels in P. Each successful root callback
// returns the dependencies of that root in its own lineage. A failed
// callback discards all candidates, even after earlier roots succeeded.
fn family<
    P: Copy, K: Ord, I, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>,
    A: Fn(P) -> Result<K, E>, T: Fn(P) -> Result<TopDependencies<P>, E>,
>(
    roots: &[P], listed: Vec<K>, accounted: &BTreeSet<K>, target: &K,
    open_top: &T, open_page: &R, address: &A,
    Ghost(tops): Ghost<Tops<P>>, Ghost(links): Ghost<Link<P>>, Ghost(hit): Ghost<Hit<P>>,
) -> (out: (BTreeSet<K>, usize, Ghost<nat>))
    requires
        obeys_cmp::<K>(), btree_set_inv(accounted), top_contract(open_top, tops),
        reader_contract(open_page, links), address_contract(address, target, hit),
    ensures
        btree_set_inv(&out.0), out.0@.len() <= listed@.len(),
        out.1 <= roots.len(), out.2@ <= budget(roots@.take(out.1 as int), tops),
        out.1 < roots.len() ==> out.0@.is_empty(),
        member(out.0@, *target) ==> member(listed@.to_set(), *target)
            && !member(accounted@, *target)
            && forall|i: int| 0 <= i < roots.len() ==>
                !hit(#[trigger] roots@[i]) && !protected(&tops(roots@[i]), links, hit),
{
    let mut keys = catalog_candidates::unaccounted(listed, accounted);
    let mut i = 0usize;
    let ghost mut work = 0nat;
    while i < roots.len() && !keys.is_empty()
        invariant
            obeys_cmp::<K>(), top_contract(open_top, tops),
            reader_contract(open_page, links), address_contract(address, target, hit),
            btree_set_inv(&keys), keys@.len() <= listed@.len(),
            i <= roots.len(), work <= budget(roots@.take(i as int), tops),
            member(keys@, *target) ==> member(listed@.to_set(), *target)
                && !member(accounted@, *target)
                && forall|j: int| 0 <= j < i ==>
                    !hit(#[trigger] roots@[j]) && !protected(&tops(roots@[j]), links, hit),
        decreases roots.len() - i,
    {
        let root = roots[i];
        let ghost prior = keys@;
        proof {
            next_root(roots@, i as int, tops);
            work = work + 1;
        }
        match open_top(root) {
            Err(_) => {
                let more = visit(&mut keys, root, false, address, target, Ghost(hit));
                assert(!more && keys@.is_empty());
            },
            Ok(d) => {
                assert(open_top.ensures((root,), Ok(d)));
                let (remaining, pending, used) =
                    prefix(root, &d, keys, target, open_page, address, None, Ghost(links), Ghost(hit));
                assert(pending@.len() == 0);
                proof { work = work + used@; }
                keys = remaining;
            },
        }
        proof {
            if member(keys@, *target) {
                assert(member(prior, *target));
                assert forall|j: int| 0 <= j < i + 1 implies
                    !hit(#[trigger] roots@[j]) && !protected(&tops(roots@[j]), links, hit) by {
                    if j == i { assert(roots@[j] == root); }
                }
            }
        }
        i += 1;
    }
    (keys, i, Ghost(work))
}

}
