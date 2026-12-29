------------------------ MODULE NetAndGrpcConcurrency ------------------------
\* Network transport, TLS handshake/expiry, gRPC/Flight SQL admission & deadline,
\* fenced egress, request-body stall detection, delivery grants, and outbound
\* HTTP connection pool concurrency protocol for:
\* rust/crates/net (lib.rs, listen.rs, tcp.rs, tls/mod.rs),
\* rust/crates/grpc (admission.rs, deadline.rs, egress.rs, request_body.rs,
\*   router.rs, server.rs),
\* rust/crates/flight-sql (messages.rs, server.rs, service.rs, state.rs),
\* rust/crates/outbound (aws.rs, connector.rs, http_client.rs, infrastructure.rs),
\* rust/crates/native-api (grpc/session_service.rs).
\* One bounded outbound wait is one admitted call.
\* A ready result wins the same poll as an elapsed deadline in client admin.rs
\* and database.rs (in_time), client feed/shared.rs (hear with an armed timer),
\* blob/spaces.rs (RegisterSpace::within), fold-persisted durable_roots/fetch.rs
\* (bounded), and identity-issuer main.rs
\* (next_invocation through the headers and post through the body).
\* The issuer register body read in s3/registers.rs and the batch send in
\* telemetry/metric_export/cloudwatch.rs delegate deadline selection to within.
\* The outcome of the operation itself may be an error.
EXTENDS Naturals, FiniteSets

CONSTANTS Conns, Calls, MaxOpenConns, MaxCalls

VARIABLES
  connState,      \* Per-connection lifecycle state.
  peerExpired,    \* Whether the peer certificate/lifetime deadline has elapsed.
  callState,      \* Per-RPC/stream lifecycle state.
  callConn,       \* Connection carrying each active call, or "none".
  deadlineHit,    \* Whether the call's request/cutoff deadline elapsed.
  bodyStalled,    \* Whether the request body stalled past its frame limit.
  poolCheckedOut  \* Whether an outbound pooled connection is leased to a body.

vars == <<connState, peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

ConnStates == {"idle", "handshaking", "open", "closing", "closed"}
CallStates == {"idle", "admitted", "streaming", "ready", "fenced", "done"}

ActiveConns == Cardinality({c \in Conns : connState[c] \in {"handshaking", "open", "closing"}})
ActiveCalls == Cardinality({r \in Calls : callState[r] \in {"admitted", "streaming", "ready", "fenced"}})

\* client/hedge.rs, Hedges::exchange. Times name polls, not wall-clock instants.
\* The original is polled before the timer and again before a fired copy.
\* A transient answer defers to the other copy only if both were sent.
Exchange(first, due, permit, second, transient) ==
  IF first <= due \/ ~permit
  THEN [sent |-> 1, winner |-> "first", finished |-> first]
  ELSE LET early == IF first <= second THEN "first" ELSE "second"
           other == IF early = "first" THEN "second" ELSE "first"
           winner == IF early \in transient THEN other ELSE early
       IN [sent |-> 2, winner |-> winner, finished |-> IF winner = "first" THEN first ELSE second]

\* Three poll positions cover every ordering and tie among the three events.
\* The second reply can be ready as soon as the copy is sent.
HedgedReadOrder ==
  \A first, due \in 0..2, permit \in BOOLEAN, transient \in SUBSET {"first", "second"} :
    \A second \in due..2 :
      LET read == Exchange(first, due, permit, second, transient)
      IN /\ (read.sent = 2) <=> (permit /\ due < first)
         /\ read.sent = 1 => (read.winner = "first" /\ read.finished = first)
         /\ read.sent = 2 =>
              /\ (read.winner = "second") <=>
                   (IF second < first THEN "second" \notin transient ELSE "first" \in transient)
              /\ read.finished >= due
              /\ read.finished = (IF read.winner = "first" THEN first ELSE second)

TypeOK ==
  /\ connState \in [Conns -> ConnStates]
  /\ peerExpired \in [Conns -> BOOLEAN]
  /\ callState \in [Calls -> CallStates]
  /\ callConn \in [Calls -> Conns \cup {"none"}]
  /\ deadlineHit \in [Calls -> BOOLEAN]
  /\ bodyStalled \in [Calls -> BOOLEAN]
  /\ poolCheckedOut \in [Conns -> BOOLEAN]

Init ==
  /\ connState = [c \in Conns |-> "idle"]
  /\ peerExpired = [c \in Conns |-> FALSE]
  /\ callState = [r \in Calls |-> "idle"]
  /\ callConn = [r \in Calls |-> "none"]
  /\ deadlineHit = [r \in Calls |-> FALSE]
  /\ bodyStalled = [r \in Calls |-> FALSE]
  /\ poolCheckedOut = [c \in Conns |-> FALSE]

StartHandshake(c) ==
  /\ connState[c] = "idle"
  /\ ~peerExpired[c]
  /\ ActiveConns < MaxOpenConns
  /\ connState' = [connState EXCEPT ![c] = "handshaking"]
  /\ UNCHANGED <<peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

CompleteHandshake(c) ==
  /\ connState[c] = "handshaking"
  /\ ~peerExpired[c]
  /\ connState' = [connState EXCEPT ![c] = "open"]
  /\ UNCHANGED <<peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

FailHandshakeTimeout(c) ==
  /\ connState[c] = "handshaking"
  /\ connState' = [connState EXCEPT ![c] = "closed"]
  /\ UNCHANGED <<peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

\* Observing wall or monotonic peer expiry permanently stops new admissions on the channel.
ExpirePeer(c) ==
  /\ connState[c] \in {"handshaking", "open"}
  /\ ~peerExpired[c]
  /\ peerExpired' = [peerExpired EXCEPT ![c] = TRUE]
  /\ connState' = [connState EXCEPT ![c] = IF connState[c] = "open" THEN "closing" ELSE "closed"]
  /\ UNCHANGED <<callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

RequestCloseConn(c) ==
  /\ connState[c] = "open"
  /\ connState' = [connState EXCEPT ![c] = "closing"]
  /\ UNCHANGED <<peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

CheckoutPool(c) ==
  /\ connState[c] = "open"
  /\ ~peerExpired[c]
  /\ ~poolCheckedOut[c]
  /\ poolCheckedOut' = [poolCheckedOut EXCEPT ![c] = TRUE]
  /\ UNCHANGED <<connState, peerExpired, callState, callConn, deadlineHit, bodyStalled>>

ReturnPool(c) ==
  /\ poolCheckedOut[c]
  /\ poolCheckedOut' = [poolCheckedOut EXCEPT ![c] = FALSE]
  /\ UNCHANGED <<connState, peerExpired, callState, callConn, deadlineHit, bodyStalled>>

CloseConn(c) ==
  /\ connState[c] = "closing"
  /\ ~poolCheckedOut[c]
  /\ \A r \in Calls : callConn[r] # c
  /\ connState' = [connState EXCEPT ![c] = "closed"]
  /\ UNCHANGED <<peerExpired, callState, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

AdmitCall(r, c) ==
  /\ callState[r] = "idle"
  /\ connState[c] = "open"
  /\ ~peerExpired[c]
  /\ ~deadlineHit[r]
  /\ ~bodyStalled[r]
  /\ ActiveCalls < MaxCalls
  /\ callState' = [callState EXCEPT ![r] = "admitted"]
  /\ callConn' = [callConn EXCEPT ![r] = c]
  /\ UNCHANGED <<connState, peerExpired, deadlineHit, bodyStalled, poolCheckedOut>>

StreamCall(r) ==
  /\ callState[r] = "admitted"
  /\ ~deadlineHit[r]
  /\ ~bodyStalled[r]
  /\ callConn[r] \in Conns
  /\ connState[callConn[r]] = "open"
  /\ callState' = [callState EXCEPT ![r] = "streaming"]
  /\ UNCHANGED <<connState, peerExpired, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

\* The future is polled first. Once ready, neither expiry nor a concurrent
\* connection close can turn its result into a timeout.
ReplyReady(r) ==
  /\ callState[r] \in {"admitted", "streaming"}
  /\ callState' = [callState EXCEPT ![r] = "ready"]
  /\ UNCHANGED <<connState, peerExpired, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

TriggerDeadline(r) ==
  /\ callState[r] \in {"admitted", "streaming", "ready"}
  /\ ~deadlineHit[r]
  /\ deadlineHit' = [deadlineHit EXCEPT ![r] = TRUE]
  /\ IF callState[r] = "ready"
        THEN /\ callState' = [callState EXCEPT ![r] = "done"]
             /\ callConn' = [callConn EXCEPT ![r] = "none"]
        ELSE /\ callState' = [callState EXCEPT ![r] = "fenced"]
             /\ UNCHANGED callConn
  /\ UNCHANGED <<connState, peerExpired, bodyStalled, poolCheckedOut>>

TriggerBodyStall(r) ==
  /\ callState[r] \in {"admitted", "streaming"}
  /\ ~bodyStalled[r]
  /\ bodyStalled' = [bodyStalled EXCEPT ![r] = TRUE]
  /\ callState' = [callState EXCEPT ![r] = "fenced"]
  /\ UNCHANGED <<connState, peerExpired, callConn, deadlineHit, poolCheckedOut>>

FenceCallOnClosingConn(r) ==
  /\ callState[r] \in {"admitted", "streaming"}
  /\ callConn[r] \in Conns
  /\ connState[callConn[r]] # "open"
  /\ callState' = [callState EXCEPT ![r] = "fenced"]
  /\ UNCHANGED <<connState, peerExpired, callConn, deadlineHit, bodyStalled, poolCheckedOut>>

CompleteCall(r) ==
  /\ callState[r] \in {"admitted", "streaming", "ready", "fenced"}
  /\ callState' = [callState EXCEPT ![r] = "done"]
  /\ callConn' = [callConn EXCEPT ![r] = "none"]
  /\ UNCHANGED <<connState, peerExpired, deadlineHit, bodyStalled, poolCheckedOut>>

Next ==
  \/ (\E c \in Conns :
        \/ StartHandshake(c)
        \/ CompleteHandshake(c)
        \/ FailHandshakeTimeout(c)
        \/ ExpirePeer(c)
        \/ RequestCloseConn(c)
        \/ CheckoutPool(c)
        \/ ReturnPool(c)
        \/ CloseConn(c))
  \/ (\E r \in Calls, c \in Conns : AdmitCall(r, c))
  \/ (\E r \in Calls :
        \/ StreamCall(r)
        \/ ReplyReady(r)
        \/ TriggerDeadline(r)
        \/ TriggerBodyStall(r)
        \/ FenceCallOnClosingConn(r)
        \/ CompleteCall(r))

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ \A c \in Conns : WF_vars(ReturnPool(c) \/ CloseConn(c))
  /\ \A r \in Calls : WF_vars(CompleteCall(r))

\* Safety invariants.
ConnsWithinLimit ==
  ActiveConns <= MaxOpenConns

CallsWithinPermits ==
  ActiveCalls <= MaxCalls

ExpiredPeerNotOpen ==
  \A c \in Conns : peerExpired[c] => connState[c] \in {"closing", "closed"}

DeadlineOrStallNotServing ==
  \A r \in Calls : (deadlineHit[r] \/ bodyStalled[r]) => callState[r] \in {"fenced", "done"}

ClosedConnHasNoCalls ==
  \A c \in Conns : connState[c] = "closed" => (~poolCheckedOut[c] /\ \A r \in Calls : callConn[r] # c)

DoneCallReleasesConn ==
  \A r \in Calls : callState[r] \in {"idle", "done"} => callConn[r] = "none"

\* Liveness: closing connections and fenced calls drain and release all permits.
ClosingConnReachesClosed ==
  \A c \in Conns : (connState[c] = "closing") ~> (connState[c] = "closed")

ReadyReplyWins ==
  \A r \in Calls : [][callState[r] = "ready" =>
      (callState'[r] \in {"ready", "done"} /\ (deadlineHit'[r] => callState'[r] = "done"))]_vars

\* RegisterSpace::within returns Some only if work was ready on the deadline poll.
\* A pending operation must take the timeout branch even if it could answer later.
DeadlineResolvesPoll ==
  \A r \in Calls : [][(~deadlineHit[r] /\ deadlineHit'[r]) =>
      (callState'[r] = (IF callState[r] = "ready" THEN "done" ELSE "fenced"))]_vars

FencedCallReachesDone ==
  \A r \in Calls : (callState[r] = "fenced") ~> (callState[r] = "done")
=============================================================================
