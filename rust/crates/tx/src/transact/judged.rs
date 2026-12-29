//! A record and the rows staged from it, as one value.
//!
//! [`Judged::stage`] and [`Judged::rebind`] are the only ways to one, and both derive the record and its rows in one call. No
//! holder can pair a record with the rows of another decision, from staging through append to the live tables.
//!
//! What staging itself writes is the named contract of these two calls: `db_writer::stage` for a decision and for a replayed
//! record, and the two order patches of `StagedWrite` for a decision that moves to a later position.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One record beside the rows staged from it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) struct Judged<R, W> {
    record: R,
    rows: W,
    /// Whether `rows` are still those of `record`. A settlement that rewrites the record's receipt ends it, since the staged
    /// receipt row holds the earlier one: only a replay of the record then supplies its rows.
    own: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// A table by its schema and its name.
    pub type Name = (Seq<char>, Seq<char>);

    /// One row that a record says: its table and the event that stands in it, as bytes.
    pub ghost struct RowSaid {
        pub table: Name,
        pub event: Seq<u8>,
    }

    /// What a record says of its rows over its one predecessor. The predecessor settles which deletes of a definition have
    /// another owner, and whether the deadline table is there.
    pub ghost struct Said {
        pub at: nat,
        pub time: int,
        /// For each effect, in order, the row it writes. An effect that writes none is a change of fold state.
        pub effects: Seq<Option<RowSaid>>,
        /// The rows of its table definitions and then of its deadline edits.
        pub beside: Seq<RowSaid>,
        /// Its own receipt, the last row.
        pub receipt: RowSaid,
    }

    /// One staged row. Its ordinal is its place among all rows of its record.
    pub ghost struct Row {
        pub table: Name,
        pub at: nat,
        pub ordinal: nat,
        pub event: Seq<u8>,
    }

    #[verifier::opaque]
    pub open spec fn taken(effects: Seq<Option<RowSaid>>) -> Seq<RowSaid>
        decreases effects.len(),
    {
        if effects.len() == 0 {
            Seq::empty()
        } else {
            match effects.last() {
                Some(row) => taken(effects.drop_last()).push(row),
                None => taken(effects.drop_last()),
            }
        }
    }

    #[verifier::opaque]
    pub open spec fn of_table(all: Seq<RowSaid>, table: Name, at: nat) -> Seq<Row>
        decreases all.len(),
    {
        if all.len() == 0 {
            Seq::empty()
        } else {
            let before = of_table(all.drop_last(), table, at);
            if all.last().table == table {
                before.push(Row { table, at, ordinal: (all.len() - 1) as nat, event: all.last().event })
            } else {
                before
            }
        }
    }

    impl Said {
        pub open spec fn all(self) -> Seq<RowSaid> { (taken(self.effects) + self.beside).push(self.receipt) }

        pub open spec fn rows(self, table: Name) -> Seq<Row> { of_table(self.all(), table, self.at) }

        pub open spec fn writes(self, table: Name) -> bool {
            exists|i: int| 0 <= i < self.all().len() && (#[trigger] self.all()[i]).table == table
        }
    }

    /// The view of a record. The record is a Rust value that no proof reads, so nothing defines this.
    pub uninterp spec fn said<R>(record: R) -> Said;

    /// The rows that a staged write holds for a table, in order. They are Arrow buffers that no proof reads.
    pub uninterp spec fn shown<W>(rows: W, table: Name) -> Seq<Row>;

    /// The position and the time of the batch that a staged write becomes: the row of `rtdb.batches`.
    pub uninterp spec fn stamped<W>(rows: W) -> (nat, int);

    /// Each table holds exactly the rows that the record says for it, at the record's position, and the batch has the
    /// record's position and time.
    #[verifier::opaque]
    pub open spec fn staged_as<W>(record: Said, rows: W) -> bool {
        &&& stamped(rows) == (record.at, record.time)
        &&& forall|table: Name| #[trigger] shown(rows, table) == record.rows(table)
    }

    /// `rows` are what staging `record` writes over its predecessor. That `db_writer::stage` and the two order patches give
    /// such rows is their contract. What follows from it is `verification/verus/root_cover/written.rs`.
    pub open spec fn staged_from<R, W>(record: R, rows: W) -> bool { staged_as(said(record), rows) }

    impl<R, W> Judged<R, W> {
        pub(crate) closed spec fn parts(&self) -> (R, W) { (self.record, self.rows) }

        pub(crate) closed spec fn current(&self) -> bool { self.own }

        #[verifier::type_invariant]
        closed spec fn derived(&self) -> bool {
            self.own ==> staged_from(self.record, self.rows)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, W> Judged<R, W> {
    /// The record `stage` completes from `input`, beside the rows it staged from that record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            call_requires(stage, (input,)),
            forall|r: R, w: W, x: X| #[trigger] call_ensures(stage, (input,), Ok((r, w, x))) ==> staged_from(r, w),
        ensures
            out matches Ok((judged, x)) ==> judged.current() && staged_from(judged.parts().0, judged.parts().1)
                && call_ensures(stage, (input,), Ok((judged.parts().0, judged.parts().1, x))),
            out matches Err(error) ==> call_ensures(stage, (input,), Err(error)),
    ))]
    pub(crate) fn stage<I, X, E, F: FnOnce(I) -> Result<(R, W, X), E>>(input: I, stage: F) -> Result<(Self, X), E> {
        match stage(input) {
            Ok((record, rows, rest)) => Ok((Self { record, rows, own: true }, rest)),
            Err(error) => Err(error),
        }
    }

    /// The same decision at another position: `patch` moves the record and its rows together, or declines both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            call_requires(patch, self.parts()),
            forall|r: R, w: W, x: X| staged_from(self.parts().0, self.parts().1)
                && #[trigger] call_ensures(patch, self.parts(), Ok(Some((r, w, x)))) ==> staged_from(r, w),
        ensures
            out matches Ok(Some((judged, _))) ==> self.current() && judged.current()
                && staged_from(judged.parts().0, judged.parts().1),
    ))]
    pub(crate) fn rebind<X, E, F: FnOnce(R, W) -> Result<Option<(R, W, X)>, E>>(self, patch: F) -> Result<Option<(Self, X)>, E> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if !self.own { return Ok(None); }
        match patch(self.record, self.rows) {
            Ok(Some((record, rows, rest))) => Ok(Some((Self { record, rows, own: true }, rest))),
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The same record in another holder, such as a shared pointer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            call_requires(hold, (self.parts().0,)),
            forall|s: S| staged_from(self.parts().0, self.parts().1)
                && #[trigger] call_ensures(hold, (self.parts().0,), s) ==> staged_from(s, self.parts().1),
        ensures
            out.current() == self.current(), out.parts().1 == self.parts().1,
            call_ensures(hold, (self.parts().0,), out.parts().0),
    ))]
    pub(crate) fn held<S, F: FnOnce(R) -> S>(self, hold: F) -> Judged<S, W> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        Judged { record: hold(self.record), rows: self.rows, own: self.own }
    }

    /// Replaces the record by its settled form. `kept` says whether the settlement left every input of its rows as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires kept && staged_from(old(self).parts().0, old(self).parts().1) ==> staged_from(record, old(self).parts().1),
        ensures
            final(self).parts() == (record, old(self).parts().1),
            final(self).current() == (old(self).current() && kept),
    ))]
    pub(crate) fn settle(&mut self, record: R, kept: bool) {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&*self); }
        let own = self.own && kept;
        self.own = false;
        self.record = record;
        self.own = own;
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.parts().0))]
    pub(crate) fn record(&self) -> &R { &self.record }

    /// The staged rows, for a read of the speculative head. Only [`Self::installable`] may reach the live tables.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.parts().1))]
    pub(crate) fn rows(&self) -> &W { &self.rows }

    /// The rows, while they are those of the record beside them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == self.current(),
            out matches Some(rows) ==> *rows == self.parts().1 && staged_from(self.parts().0, *rows),
    ))]
    pub(crate) fn installable(&self) -> Option<&W> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        if self.own { Some(&self.rows) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.parts()))]
    pub(crate) fn into_parts(self) -> (R, W) { (self.record, self.rows) }
}

#[cfg(test)]
mod tests {
    use super::Judged;

    #[test]
    fn a_settlement_that_rewrites_the_receipt_ends_the_staged_rows() {
        let mut judged = Judged::stage(7u8, |n| Ok::<_, ()>((n, [n; 2], ()))).unwrap().0;
        judged.settle(7, true);
        assert_eq!(judged.installable(), Some(&[7; 2]));
        judged.settle(8, false);
        assert_eq!((judged.record(), judged.rows()), (&8, &[7; 2]));
        assert!(judged.installable().is_none());
        judged.settle(8, true);
        assert!(judged.installable().is_none(), "a later settlement does not renew them");
    }

    #[test]
    fn a_record_and_its_rows_move_together_or_not_at_all() {
        let judged = |own| {
            let mut judged = Judged::stage(1u8, |n| Ok::<_, ()>((n, n * 2, ()))).unwrap().0;
            judged.settle(1, own);
            judged
        };
        let (moved, ()) = judged(true).rebind(|r, w| Ok::<_, ()>(Some((r + 1, w + 2, ())))).unwrap().unwrap();
        assert_eq!((moved.record(), moved.installable()), (&2, Some(&4)));
        assert!(judged(true).rebind(|_, _| Ok::<Option<(u8, u8, ())>, ()>(None)).unwrap().is_none());
        assert!(judged(false).rebind(|r, w| Ok::<_, ()>(Some((r, w, ())))).unwrap().is_none());
    }
}
