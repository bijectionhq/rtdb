---------------------- MODULE AdapterServerConcurrency ----------------------
\* Concurrent RPC sessions, streaming, ingress forwarding and budget release.
\* In adapter-services, run_until (data/service.rs) bounds calls and change_feed
\* (verbs.rs) delivers pages through change_page (data/adapter/change_feed.rs),
\* poll_changes (data/adapter.rs) and project_change_window (protocol/pages.rs).
\* Transport entry points include serve (ingress.rs), operator mTLS polling
\* (admin/root_admin.rs) and poll_ready in adapter-server/src/dispatch.rs.
EXTENDS Naturals, FiniteSets

CONSTANTS Sessions, MaxBudget, MaxPipeline

VARIABLES
  sessState,    \* Per-session lifecycle state.
  inflight,     \* In-flight unsettled requests on each session.
  charged,      \* Memory/watch budget units charged to each session.
  totalCharged, \* Total charged budget across all active sessions.
  nextSeq,      \* Sequence number of the last admitted submit on each session.
  committedSeq, \* Sequence number of the last committed submit on each session.
  streamClosed, \* Whether the stream is closed to further submissions/pages.
  cancelled     \* Whether client cancellation or deadline expiry fired.

vars == <<sessState, inflight, charged, totalCharged, nextSeq, committedSeq, streamClosed, cancelled>>

States == {"idle", "open", "closing", "closed"}

TypeOK ==
  /\ sessState \in [Sessions -> States]
  /\ inflight \in [Sessions -> 0..1]
  /\ charged \in [Sessions -> 0..MaxBudget]
  /\ totalCharged \in 0..MaxBudget
  /\ nextSeq \in [Sessions -> 0..MaxPipeline]
  /\ committedSeq \in [Sessions -> 0..MaxPipeline]
  /\ streamClosed \in [Sessions -> BOOLEAN]
  /\ cancelled \in [Sessions -> BOOLEAN]

Init ==
  /\ sessState = [s \in Sessions |-> "idle"]
  /\ inflight = [s \in Sessions |-> 0]
  /\ charged = [s \in Sessions |-> 0]
  /\ totalCharged = 0
  /\ nextSeq = [s \in Sessions |-> 0]
  /\ committedSeq = [s \in Sessions |-> 0]
  /\ streamClosed = [s \in Sessions |-> FALSE]
  /\ cancelled = [s \in Sessions |-> FALSE]

OpenSession(s) ==
  /\ sessState[s] = "idle"
  /\ ~cancelled[s]
  /\ totalCharged < MaxBudget
  /\ sessState' = [sessState EXCEPT ![s] = "open"]
  /\ charged' = [charged EXCEPT ![s] = 1]
  /\ totalCharged' = totalCharged + 1
  /\ streamClosed' = [streamClosed EXCEPT ![s] = FALSE]
  /\ UNCHANGED <<inflight, nextSeq, committedSeq, cancelled>>

\* Pipelined submission waits for the previous outcome before admitting the next write.
SubmitWrite(s) ==
  /\ sessState[s] = "open"
  /\ ~cancelled[s]
  /\ ~streamClosed[s]
  /\ inflight[s] = 0
  /\ nextSeq[s] < MaxPipeline
  /\ inflight' = [inflight EXCEPT ![s] = 1]
  /\ nextSeq' = [nextSeq EXCEPT ![s] = @ + 1]
  /\ UNCHANGED <<sessState, charged, totalCharged, committedSeq, streamClosed, cancelled>>

CompleteWrite(s) ==
  /\ inflight[s] = 1
  /\ sessState[s] \in {"open", "closing"}
  /\ inflight' = [inflight EXCEPT ![s] = 0]
  /\ committedSeq' = [committedSeq EXCEPT ![s] = IF ~streamClosed[s] THEN nextSeq[s] ELSE @]
  /\ UNCHANGED <<sessState, charged, totalCharged, nextSeq, streamClosed, cancelled>>

\* A session loss delivers a refusal and closes the stream to further pipelined writes.
FailWriteAndClose(s) ==
  /\ inflight[s] = 1
  /\ sessState[s] = "open"
  /\ inflight' = [inflight EXCEPT ![s] = 0]
  /\ streamClosed' = [streamClosed EXCEPT ![s] = TRUE]
  /\ sessState' = [sessState EXCEPT ![s] = "closing"]
  /\ UNCHANGED <<charged, totalCharged, nextSeq, committedSeq, cancelled>>

\* Client cancellation or request deadline stops new admissions and begins closing.
CancelOrExpire(s) ==
  /\ sessState[s] = "open"
  /\ ~cancelled[s]
  /\ cancelled' = [cancelled EXCEPT ![s] = TRUE]
  /\ streamClosed' = [streamClosed EXCEPT ![s] = TRUE]
  /\ sessState' = [sessState EXCEPT ![s] = "closing"]
  /\ UNCHANGED <<inflight, charged, totalCharged, nextSeq, committedSeq>>

CloseSession(s) ==
  /\ sessState[s] = "closing"
  /\ inflight[s] = 0
  /\ sessState' = [sessState EXCEPT ![s] = "closed"]
  /\ totalCharged' = totalCharged - charged[s]
  /\ charged' = [charged EXCEPT ![s] = 0]
  /\ streamClosed' = [streamClosed EXCEPT ![s] = TRUE]
  /\ UNCHANGED <<inflight, nextSeq, committedSeq, cancelled>>

Progress(s) ==
  \/ CompleteWrite(s)
  \/ CloseSession(s)

Next ==
  \E s \in Sessions :
    \/ OpenSession(s)
    \/ SubmitWrite(s)
    \/ FailWriteAndClose(s)
    \/ CancelOrExpire(s)
    \/ Progress(s)

Spec == Init /\ [][Next]_vars /\ \A s \in Sessions : WF_vars(Progress(s))

\* Safety invariants.
BudgetNeverExceeded ==
  totalCharged <= MaxBudget

SubmitPipelineOrdered ==
  \A s \in Sessions : committedSeq[s] <= nextSeq[s] /\ nextSeq[s] - committedSeq[s] <= 1

ClosedReleasesBudget ==
  \A s \in Sessions : sessState[s] = "closed" => (charged[s] = 0 /\ inflight[s] = 0)

CancelledIsNotOpen ==
  \A s \in Sessions : cancelled[s] => sessState[s] \in {"closing", "closed"}

ClosedStreamNoInFlightWhenClosed ==
  \A s \in Sessions : sessState[s] = "closed" => streamClosed[s]

\* Liveness: every closing or cancelled session drains and releases its budget.
ClosingReachesClosed ==
  \A s \in Sessions : (sessState[s] = "closing") ~> (sessState[s] = "closed")
=============================================================================
