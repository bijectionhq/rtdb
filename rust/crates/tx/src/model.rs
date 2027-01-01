//! The writer binds the query engine's attempt counters and authenticated answers to a guarded write.

use rtdb_query::{sections::query_witness::QueryReplay, submit::SubmitWork};
pub use rtdb_tx_derive::model::{
    AnswerFloor, AssignedTime, CatalogEffect, Cell, Decision, Declaration, Effects, Frame, FrameOrder,
    GrantedTime, Guard, OrderFields, PlacedEntity, RecordOrder, Row, RowEffect, SideIndexDeclaration,
    Ungranted, Version, When, Window, order_error,
};

pub type GuardedWrite = rtdb_tx_derive::model::GuardedWrite<SubmitWork, QueryReplay>;
pub type AdapterSubmission = rtdb_tx_derive::model::AdapterSubmission<SubmitWork, QueryReplay>;
pub type GuardedWriteOf<S> = rtdb_tx_derive::model::GuardedWrite<SubmitWork, QueryReplay, S>;
pub type AdapterSubmissionOf<S> = rtdb_tx_derive::model::AdapterSubmission<SubmitWork, QueryReplay, S>;
