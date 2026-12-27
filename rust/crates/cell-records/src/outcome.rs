//! Answers that a caller routes after a lifecycle act.

/// What a lifecycle request answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome<Db, Pool> {
    /// Nothing is left for this request.
    Done,
    /// A new database (create, fork, a declared loss's successor) now exists and its name binds it.
    Created { db: Db },
    /// This node writes `db` now.
    Writing { db: Db },
    /// `writer` writes the database: send the request there.
    Redirect { writer: [u8; 32] },
    /// The name or database lives in another pool.
    Elsewhere { pool: Pool },
    /// The database ended (dropped, or its name no longer binds one).
    Gone,
}
