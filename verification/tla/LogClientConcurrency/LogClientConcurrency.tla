------------------------ MODULE LogClientConcurrency ------------------------
\* Logkeeper client seat exclusivity, tenure RwLock, append/commit pipelining,
\* fenced segment rollover, scoped head publication, and keeper directory/probe
\* coordination for rust/crates/log:
\* seat.rs, segment_log.rs, segment_log/scan.rs, scoped_head.rs,
\* scoped_head/annex_records.rs, scoped_head/replaced.rs, held_votes.rs,
\* database_scope/keeper_release.rs, served.rs, keeper/directory.rs,
\* probe.rs, and time.rs.
EXTENDS Naturals, FiniteSets

CONSTANTS MaxTenure, MaxRoom, MaxLsn

VARIABLES
  tenure,        \* Current seat tenure epoch.
  seatLock,      \* Seat RwLock mode: "free", "shared" (sends in flight), or "exclusive" (fence/roll).
  inflight,      \* Number of concurrent sends holding the shared tenure read guard.
  nextLsn,       \* Next append position allocated in the current segment.
  committedLsn,  \* Highest contiguous quorum-committed position.
  fencedEnd,     \* Fenced ceiling of the current segment.
  headTenure,    \* Highest tenure published to the scoped head register.
  dirRefreshing, \* Whether the keeper directory refresh mutex is held.
  probeActive,   \* Whether a keeper probe or time collection round is active.
  fencePending   \* Whether a fence/rollover has been requested.

vars == <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, dirRefreshing, probeActive, fencePending>>

LockModes == {"free", "shared", "exclusive"}

TypeOK ==
  /\ tenure \in 1..MaxTenure
  /\ seatLock \in LockModes
  /\ inflight \in 0..MaxRoom
  /\ nextLsn \in 0..MaxLsn
  /\ committedLsn \in 0..MaxLsn
  /\ fencedEnd \in 0..MaxLsn
  /\ headTenure \in 1..MaxTenure
  /\ dirRefreshing \in BOOLEAN
  /\ probeActive \in BOOLEAN
  /\ fencePending \in BOOLEAN

Init ==
  /\ tenure = 1
  /\ seatLock = "free"
  /\ inflight = 0
  /\ nextLsn = 0
  /\ committedLsn = 0
  /\ fencedEnd = MaxLsn
  /\ headTenure = 1
  /\ dirRefreshing = FALSE
  /\ probeActive = FALSE
  /\ fencePending = FALSE

\* Acquire shared tenure guard across an append send within bounded room.
SendAppend ==
  /\ ~fencePending
  /\ seatLock \in {"free", "shared"}
  /\ inflight < MaxRoom
  /\ nextLsn < fencedEnd
  /\ nextLsn < MaxLsn
  /\ seatLock' = "shared"
  /\ inflight' = inflight + 1
  /\ nextLsn' = nextLsn + 1
  /\ UNCHANGED <<tenure, committedLsn, fencedEnd, headTenure, dirRefreshing, probeActive, fencePending>>

\* Confirm the next contiguous committed position and release one shared guard.
CommitPrefix ==
  /\ inflight > 0
  /\ seatLock = "shared"
  /\ committedLsn < nextLsn
  /\ committedLsn' = committedLsn + 1
  /\ inflight' = inflight - 1
  /\ seatLock' = IF inflight = 1 THEN "free" ELSE "shared"
  /\ UNCHANGED <<tenure, nextLsn, fencedEnd, headTenure, dirRefreshing, probeActive, fencePending>>

\* An in-flight append is refused or cancelled and releases its shared guard.
RefuseInFlight ==
  /\ inflight > 0
  /\ seatLock = "shared"
  /\ inflight' = inflight - 1
  /\ seatLock' = IF inflight = 1 THEN "free" ELSE "shared"
  /\ UNCHANGED <<tenure, nextLsn, committedLsn, fencedEnd, headTenure, dirRefreshing, probeActive, fencePending>>

RequestFence ==
  /\ ~fencePending
  /\ tenure < MaxTenure
  /\ fencePending' = TRUE
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, dirRefreshing, probeActive>>

\* Exclusive write guard on the seat fences the segment at the confirmed end.
BeginExclusiveFence ==
  /\ fencePending
  /\ seatLock = "free"
  /\ inflight = 0
  /\ seatLock' = "exclusive"
  /\ fencedEnd' = committedLsn
  /\ nextLsn' = committedLsn
  /\ UNCHANGED <<tenure, inflight, committedLsn, headTenure, dirRefreshing, probeActive, fencePending>>

CompleteRollover ==
  /\ fencePending
  /\ seatLock = "exclusive"
  /\ tenure < MaxTenure
  /\ tenure' = tenure + 1
  /\ headTenure' = IF tenure + 1 > headTenure THEN tenure + 1 ELSE headTenure
  /\ seatLock' = "free"
  /\ fencePending' = FALSE
  /\ nextLsn' = committedLsn
  /\ fencedEnd' = MaxLsn
  /\ UNCHANGED <<inflight, committedLsn, dirRefreshing, probeActive>>

PublishHead ==
  /\ headTenure < tenure
  /\ headTenure' = tenure
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, dirRefreshing, probeActive, fencePending>>

StartDirRefresh ==
  /\ ~dirRefreshing
  /\ dirRefreshing' = TRUE
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, probeActive, fencePending>>

EndDirRefresh ==
  /\ dirRefreshing
  /\ dirRefreshing' = FALSE
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, probeActive, fencePending>>

StartProbe ==
  /\ ~probeActive
  /\ probeActive' = TRUE
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, dirRefreshing, fencePending>>

EndProbe ==
  /\ probeActive
  /\ probeActive' = FALSE
  /\ UNCHANGED <<tenure, seatLock, inflight, nextLsn, committedLsn, fencedEnd, headTenure, dirRefreshing, fencePending>>

FenceProgress ==
  \/ RefuseInFlight
  \/ BeginExclusiveFence
  \/ CompleteRollover

Next ==
  \/ SendAppend
  \/ CommitPrefix
  \/ RequestFence
  \/ PublishHead
  \/ StartDirRefresh
  \/ EndDirRefresh
  \/ StartProbe
  \/ EndProbe
  \/ FenceProgress

Spec == Init /\ [][Next]_vars /\ WF_vars(FenceProgress)

\* Safety invariants.
SeatExclusion ==
  /\ (seatLock = "exclusive" => inflight = 0)
  /\ (seatLock = "shared" <=> inflight > 0)

CommitWithinBounds ==
  committedLsn <= nextLsn /\ nextLsn <= fencedEnd

InFlightWithinRoom ==
  inflight <= MaxRoom

HeadTenureWithinSeat ==
  headTenure <= tenure

\* Temporal safety & liveness properties.
MonotonicTenure ==
  [][tenure' >= tenure /\ headTenure' >= headTenure /\ committedLsn' >= committedLsn]_vars

PendingFenceCompletes ==
  fencePending ~> ~fencePending
=============================================================================
