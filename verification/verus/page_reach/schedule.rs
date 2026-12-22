use crate::tasks::{self, Task, TopDependencies, jobs, single};
use vstd::prelude::*;
verus! {
proof fn tagged<P>(kind: Task, pages: Seq<P>, job: Task, page: P)
    ensures jobs(kind, pages).contains((job, page)) == (kind == job && pages.contains(page)),
{
    if jobs(kind, pages).contains((job, page)) {
        let i = jobs(kind, pages).lemma_contains_to_index((job, page));
        assert(jobs(kind, pages)[i] == (kind, pages[i]));
    }
    if kind == job && pages.contains(page) {
        let i = pages.lemma_contains_to_index(page);
        assert(jobs(kind, pages)[i] == (job, page));
    }
}

proof fn reversed<P>(pages: Seq<P>, page: P)
    ensures pages.reverse().contains(page) == pages.contains(page),
{
    if pages.contains(page) {
        let i = pages.lemma_contains_to_index(page);
        assert(pages.reverse()[pages.len() - 1 - i] == page);
    }
    if pages.reverse().contains(page) {
        let i = pages.reverse().lemma_contains_to_index(page);
        assert(pages[pages.len() - 1 - i] == page);
    }
}

proof fn present<P>(slot: Option<P>, p: P)
    ensures single(slot).contains(p) == (slot == Some(p)),
{
    if single(slot).contains(p) {
        let i = single(slot).lemma_contains_to_index(p);
        assert(i == 0);
    }
    if slot == Some(p) {
        assert(single(slot)[0] == p);
    }
}

pub(super) proof fn placement<P>(d: &TopDependencies<P>, sketches: bool, job: Task, p: P)
    ensures d.pending(sketches).contains((job, p)) == match job {
        Task::Top => false,
        Task::Table => d.tables@.contains(p),
        Task::Census(left) => left == tasks::KEY_BYTES && d.census == Some(p),
        Task::Page => d.meta@.contains(p) || d.schema == Some(p) || d.stats == Some(p)
            || (sketches && d.sketches@.contains(p)),
    },
{
    broadcast use vstd::seq_lib::lemma_seq_concat_contains_all_elements;
    tagged(Task::Table, d.tables@.reverse(), job, p);
    tagged(Task::Census(tasks::KEY_BYTES), single(d.census), job, p);
    tagged(Task::Page, d.leaves(sketches), job, p);
    reversed(d.tables@, p);
    present(d.census, p);
    present(d.stats, p);
    present(d.schema, p);
    assert(Seq::<P>::empty().contains(p) == false);
}

pub(super) proof fn published<P>(d: &TopDependencies<P>, sketches: bool, p: P)
    ensures d.direct().contains(p) == (d.pending(sketches).contains((Task::Census(tasks::KEY_BYTES), p))
        || d.pending(sketches).contains((Task::Table, p))
        || d.pending(sketches).contains((Task::Page, p))
        || (!sketches && d.sketches@.contains(p))),
{
    broadcast use vstd::seq_lib::lemma_seq_concat_contains_all_elements;
    placement(d, sketches, Task::Census(tasks::KEY_BYTES), p);
    placement(d, sketches, Task::Table, p);
    placement(d, sketches, Task::Page, p);
    present(d.census, p);
    present(d.stats, p);
    present(d.schema, p);
}

// Run both production projections. An index-only walk can skip exactly
// those sketches that are not also named by a mandatory dependency.
fn scheduled<P: Copy>(d: &TopDependencies<P>, sketches: bool, p: P) {
    let written = d.children();
    let todo = d.schedule(sketches);
    proof {
        published(d, sketches, p);
        placement(d, sketches, Task::Top, p);
        placement(d, sketches, Task::Page, p);
        let visits = todo@.contains((Task::Census(tasks::KEY_BYTES), p)) || todo@.contains((Task::Table, p))
            || todo@.contains((Task::Page, p));
        assert(!todo@.contains((Task::Top, p)));
        assert forall|node: (Task, P)| #[trigger] todo@.contains(node)
            implies tasks::rank(node.0) < tasks::rank(Task::Top) by {
            placement(d, sketches, node.0, node.1);
        }
        assert(written@.contains(p) == (visits || (!sketches && d.sketches@.contains(p))));
        assert(sketches ==> written@.contains(p) == visits);
        assert(d.meta@.contains(p) ==> visits);
        assert(todo@.len() + (if sketches { 0 } else { d.sketches@.len() }) == written@.len());
    }
}

fn descendants<K, P: Copy>(earlier: Vec<(Task, P)>, rows: &[(K, P)], parent: Task, p: P) {
    let mut pending = earlier;
    let expanded = tasks::descend(&mut pending, rows, parent);
    if !expanded {
        assert(pending@ == earlier@);
        assert(rows.len() > 0 && parent != Task::Table);
        return;
    }
    proof {
        let more = pending@.skip(earlier@.len() as int);
        let kind = tasks::child(parent);
        if rows.len() > 0 { assert(tasks::rank(kind) < tasks::rank(parent)); }
        assert(pending@.take(earlier@.len() as int) =~= earlier@);
        assert(more.len() == rows@.len());
        assert forall|i: int| 0 <= i < rows@.len() implies
            #[trigger] more[i] == (kind, rows@[i].1) by {}
        if more.contains((kind, p)) {
            let i = more.lemma_contains_to_index((kind, p));
            assert(rows@[i].1 == p);
        }
        if exists|i: int| 0 <= i < rows@.len() && #[trigger] rows@[i].1 == p {
            let i = choose|i: int| 0 <= i < rows@.len() && #[trigger] rows@[i].1 == p;
            assert(more[i] == (kind, p));
        }
        assert(more.contains((kind, p)) == exists|i: int| 0 <= i < rows@.len() && #[trigger] rows@[i].1 == p);
    }
}

}
