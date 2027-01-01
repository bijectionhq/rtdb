//! The direct edges of a checkpoint and the worklist for streaming its pages.
//! The last pending task runs first. No table is fetched to emit a leaf name.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct TopDependencies<P> {
    pub(super) meta: Vec<P>,
    pub(super) census: Option<P>,
    pub(super) schema: Vec<P>,
    pub(super) series: Vec<P>,
    pub(super) stats: Option<P>,
    pub(super) sketches: Vec<P>,
    pub(super) tables: Vec<P>,
}

/// One branch label byte per four bits of the two 128-bit IIDs of a census row.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const KEY_BYTES: u8 = 64;

#[derive(Clone, Copy)]
pub(super) enum Task {
    Top,
    Table,
    Census(u8),
    Page,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn child(parent: Task) -> Task {
        match parent {
            Task::Census(left) => Task::Census(if left > 0 { (left - 1) as u8 } else { 0 }),
            _ => Task::Page,
        }
    }

    pub(super) open spec fn accepted(parent: Task, count: int) -> bool {
        count == 0 || parent == Task::Table || (parent matches Task::Census(left) && left > 0)
    }

    pub(super) open spec fn rank(task: Task) -> int {
        match task {
            Task::Top => KEY_BYTES as int + 2,
            Task::Census(left) => left + 1,
            Task::Table => 1,
            Task::Page => 0,
        }
    }

    pub(super) open spec fn single<P>(page: Option<P>) -> Seq<P> {
        match page { Some(p) => seq![p], None => Seq::empty() }
    }

    pub(super) open spec fn jobs<P>(kind: Task, pages: Seq<P>) -> Seq<(Task, P)> {
        pages.map_values(|p: P| (kind, p))
    }

    impl<P> TopDependencies<P> {
        pub(super) open spec fn leaves(&self, sketches: bool) -> Seq<P> {
            self.meta@ + self.schema@ + self.series@ + single(self.stats) +
                if sketches { self.sketches@ } else { Seq::empty() }
        }

        pub(super) open spec fn direct(&self) -> Seq<P> {
            self.tables@ + self.meta@ + single(self.census) + self.schema@ + self.series@
                + single(self.stats) + self.sketches@
        }

        pub(super) open spec fn pending(&self, sketches: bool) -> Seq<(Task, P)> {
            jobs(Task::Table, self.tables@.reverse()) + jobs(Task::Census(KEY_BYTES), single(self.census))
                + jobs(Task::Page, self.leaves(sketches))
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + pages@,
))]
fn copy<P: Copy>(out: &mut Vec<P>, pages: &[P]) {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= pages.len(), out@ == old(out)@ + pages@.take(i as int),
        decreases pages.len() - i,
    ))]
    while i < pages.len() {
        out.push(pages[i]);
        i += 1;
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + jobs(Task::Page, pages@),
))]
fn leaves<P: Copy>(out: &mut Vec<(Task, P)>, pages: &[P]) {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= pages.len(), out@ == old(out)@ + jobs(Task::Page, pages@.take(i as int)),
        decreases pages.len() - i,
    ))]
    while i < pages.len() {
        out.push((Task::Page, pages[i]));
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= old(out)@ + jobs(Task::Page, pages@.take(i as int))); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P: Copy> TopDependencies<P> {
    /// Publication edges preserve table order and every child slot.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.direct(),))]
    pub(super) fn children(&self) -> Vec<P> {
        let mut out = Vec::new();
        copy(&mut out, &self.tables);
        copy(&mut out, &self.meta);
        if let Some(page) = self.census { out.push(page); }
        copy(&mut out, &self.schema);
        copy(&mut out, &self.series);
        if let Some(page) = self.stats { out.push(page); }
        copy(&mut out, &self.sketches);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.direct()); }
        out
    }

    /// The walk emits ordinary child pages, expands the census, then
    /// opens one table at a time in its original order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.pending(sketches),))]
    pub(super) fn schedule(&self, sketches: bool) -> Vec<(Task, P)> {
        let mut out = Vec::new();
        let mut i = self.tables.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.tables.len(),
                out@ == jobs(Task::Table, self.tables@.skip(i as int).reverse()),
            decreases i,
        ))]
        while i > 0 {
            i -= 1;
            out.push((Task::Table, self.tables[i]));
            #[cfg(verus_keep_ghost)]
            proof! { assert(out@ =~= jobs(Task::Table, self.tables@.skip(i as int).reverse())); }
        }
        if let Some(page) = self.census { out.push((Task::Census(KEY_BYTES), page)); }
        leaves(&mut out, &self.meta);
        leaves(&mut out, &self.schema);
        leaves(&mut out, &self.series);
        if let Some(page) = self.stats { out.push((Task::Page, page)); }
        if sketches { leaves(&mut out, &self.sketches); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.pending(sketches)); }
        out
    }
}

/// One census edge consumes one byte of row identity even across spaces.
/// Reject an overlong branch before changing any pending work.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == accepted(parent, rows@.len() as int),
        !out ==> final(todo)@ == old(todo)@,
        out ==> final(todo)@ == old(todo)@ +
            rows@.map_values(|row: (K, P)| (child(parent), row.1)),
        out && rows.len() > 0 ==> rank(child(parent)) < rank(parent),
))]
pub(super) fn descend<K, P: Copy>(todo: &mut Vec<(Task, P)>, rows: &[(K, P)], parent: Task) -> bool {
    if rows.is_empty() { return true; }
    let kind = match parent {
        Task::Table => Task::Page,
        Task::Census(left) if left > 0 => Task::Census(left - 1),
        _ => return false,
    };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows.len(),
            todo@ == old(todo)@ + rows@.take(i as int).map_values(|row: (K, P)| (kind, row.1)),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        todo.push((kind, rows[i].1));
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(todo@ =~= old(todo)@ + rows@.take(i as int).map_values(|row: (K, P)| (kind, row.1)));
        }
    }
    true
}
