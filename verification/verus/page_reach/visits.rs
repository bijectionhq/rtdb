//! End-to-end protection for the full root walk. A target key can be
//! named by several references. Every matching reference must yield an
//! equal key on successful opening. No injectivity assumption is needed.

use crate::{
    catalog_candidates::{self, member, same},
    schedule,
    tasks::{self, Task, TopDependencies},
};
use std::collections::BTreeSet;
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::btree_set_inv};

verus! {
type Link<P> = spec_fn(Task, P, P) -> bool;
type Hit<P> = spec_fn(P) -> bool;

spec fn points<P>(node: (Task, P), child: (Task, P), links: Link<P>) -> bool {
    links(node.0, node.1, child.1) && match node.0 {
        Task::Table => child.0 == Task::Page,
        Task::Census => child.0 == Task::Census,
        _ => false,
    }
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
        assert(leads((Task::Census, p), 0, links, hit));
    }
}

// The root-side predicate is defined entirely by publication fields.
// A nonempty path can continue only through a table or census page.
spec fn protected<P>(d: &TopDependencies<P>, links: Link<P>, hit: Hit<P>) -> bool {
    (exists|p: P| #[trigger] d.direct().contains(p) && hit(p)) ||
    (exists|p: P, depth: nat| d.tables@.contains(p) &&
        #[trigger] leads((Task::Table, p), depth, links, hit)) ||
    (exists|p: P, depth: nat| d.census == Some(p) &&
        #[trigger] leads((Task::Census, p), depth, links, hit))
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
        #[trigger] leads((Task::Census, p), depth, links, hit) {
        let (p, depth) = choose|p: P, depth: nat| d.census == Some(p) &&
            #[trigger] leads((Task::Census, p), depth, links, hit);
        schedule::placement(d, true, Task::Census, p);
        assert(leads((Task::Census, p), depth, links, hit));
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
            Task::Census => { assert(leads((Task::Census, p), depth, links, hit)); }
        }
        assert(protected(d, links, hit));
    }
}

spec fn supplied<I, P>(node: (Task, P), rows: Seq<(I, P)>, links: Link<P>) -> bool {
    forall|p: P| #[trigger] links(node.0, node.1, p) ==>
        exists|i: int| 0 <= i < rows.len() && #[trigger] rows[i].1 == p
}

proof fn expanded<I, P>(
    earlier: Seq<(Task, P)>, node: (Task, P), rows: Seq<(I, P)>,
    next: Seq<(Task, P)>, links: Link<P>, recursive: bool,
)
    requires
        below(earlier), supplied(node, rows, links),
        node.0 == (if recursive { Task::Census } else { Task::Table }),
        next == earlier + rows.map_values(|row: (I, P)|
            (if recursive { Task::Census } else { Task::Page }, row.1)),
    ensures below(next), expands(earlier, node, next, links),
{
    broadcast use vstd::seq_lib::lemma_seq_concat_contains_all_elements;
    let kind = if recursive { Task::Census } else { Task::Page };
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
    (forall|job: Task, p: P| (job == Task::Census || job == Task::Table) ==>
        #[trigger] open_page.requires((job, p))) &&
    (forall|job: Task, p: P, rows: Vec<(I, P)>| (job == Task::Census || job == Task::Table) &&
        #[trigger] open_page.ensures((job, p), Ok(rows)) ==> supplied((job, p), rows@, links))
}

fn expand<I, P: Copy, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>>(
    pending: &mut Vec<(Task, P)>, node: (Task, P), open_page: &R,
    Ghost(links): Ghost<Link<P>>,
) -> (out: Result<(), E>)
    requires
        below(old(pending)@), reader_contract(open_page, links), node.0 != Task::Top,
    ensures
        out is Ok ==> below(final(pending)@) && expands(old(pending)@, node, final(pending)@, links),
{
    let recursive = match node.0 {
        Task::Page => return Ok(()),
        Task::Census => true,
        Task::Table => false,
        Task::Top => unreachable!(),
    };
    let rows = match open_page(node.0, node.1) {
        Ok(rows) => rows,
        Err(error) => return Err(error),
    };
    tasks::descend(pending, &rows, recursive);
    proof {
        assert(open_page.ensures((node.0, node.1), Ok(rows)));
        expanded(old(pending)@, node, rows@, pending@, links, recursive);
    }
    Ok(())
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
    keys: &mut BTreeSet<K>, p: P, opened: Result<(), E>, address: &A, target: &K,
    Ghost(hit): Ghost<Hit<P>>,
) -> (more: bool)
    requires
        obeys_cmp::<K>(), btree_set_inv(old(keys)), address_contract(address, target, hit),
    ensures
        btree_set_inv(final(keys)), final(keys)@.len() <= old(keys)@.len(),
        more ==> opened is Ok,
        !more ==> final(keys)@.is_empty(),
        member(final(keys)@, *target) ==> member(old(keys)@, *target) && !hit(p),
{
    let key = match opened {
        Ok(()) => address(p),
        Err(error) => Err(error),
    };
    match catalog_candidates::protect(keys, key.as_ref()) {
        Ok(more) => more,
        Err(_) => false,
    }
}

// Observe any finite prefix after opening a top page. If a target is
// still a candidate and the published top reaches it, at least one path
// to it starts at a pending task. A drained stack has no such path. The limit here
// is the observation point and adds no bound to the async stream.
fn prefix<
    P: Copy, K: Ord, I, E, R: Fn(Task, P) -> Result<Vec<(I, P)>, E>,
    A: Fn(P) -> Result<K, E>,
>(
    root: P, d: &TopDependencies<P>, listed: Vec<K>, accounted: &BTreeSet<K>, target: &K,
    open_page: &R, address: &A, limit: usize, Ghost(links): Ghost<Link<P>>, Ghost(hit): Ghost<Hit<P>>,
) -> (out: (BTreeSet<K>, Vec<(Task, P)>, usize))
    requires
        obeys_cmp::<K>(), btree_set_inv(accounted),
        reader_contract(open_page, links), address_contract(address, target, hit),
    ensures
        btree_set_inv(&out.0), out.0@.len() <= listed@.len(), out.2 <= limit,
        out.1@.len() != 0 ==> out.2 == limit,
        member(out.0@, *target) ==> member(listed@.to_set(), *target)
            && !member(accounted@, *target) && !hit(root)
            && (protected(d, links, hit) ==> owed(out.1@, links, hit)),
        out.1@.len() == 0 && member(out.0@, *target) ==>
            !protected(d, links, hit)
            && forall|p: P| #[trigger] d.direct().contains(p) ==> !hit(p),
{
    let mut keys = catalog_candidates::unaccounted(listed, accounted);
    if !visit(&mut keys, root, Ok(()), address, target, Ghost(hit)) {
        return (keys, Vec::new(), 0);
    }
    let mut pending = d.schedule(true);
    proof { initial(d, links, hit); projection(d, links, hit); }
    let mut done = 0usize;
    while !pending.is_empty() && done < limit
        invariant
            obeys_cmp::<K>(), reader_contract(open_page, links), address_contract(address, target, hit),
            btree_set_inv(&keys), keys@.len() <= listed@.len(), below(pending@), done <= limit,
            member(keys@, *target) ==> member(listed@.to_set(), *target)
                && !member(accounted@, *target) && !hit(root)
                && (protected(d, links, hit) ==> owed(pending@, links, hit)),
        decreases limit - done,
    {
        let ghost prior = pending@;
        let ghost before = keys@;
        let node = pending.pop().unwrap();
        let ghost earlier = pending@;
        proof {
            assert(prior =~= earlier.push(node));
            assert(prior.contains(node));
            assert forall|job: (Task, P)| #[trigger] earlier.contains(job) implies
                job.0 != Task::Top by {
                let i = earlier.lemma_contains_to_index(job);
                assert(prior[i] == job);
                assert(prior.contains(job));
            }
        }
        let opened = expand(&mut pending, node, open_page, Ghost(links));
        done += 1;
        if !visit(&mut keys, node.1, opened, address, target, Ghost(hit)) {
            return (keys, Vec::new(), done);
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
    (keys, pending, done)
}

}
