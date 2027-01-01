-------------------- MODULE DatabaseAndSessionConcurrency --------------------
\* Database attachment, replica cut progression, coalesced view-cache refresh,
\* read-progress waits, session placement & placed-write serialization, capture
\* rounds, statement-time cancellation, and recorded-answer/basis selection for:
\* rust/crates/database (attached.rs, attached/driver.rs, delivery/egress.rs,
\*   lib.rs, read_progress.rs, replica.rs, serving.rs, view_cache.rs),
\* rust/crates/adapter-feeds (feeds/feed.rs),
\* rust/crates/client (interests.rs, interests/{rows,subscription,views}.rs),
\* rust/crates/pool-feed (commits.rs),
\* rust/crates/session (capture.rs, connection/attached_connection.rs,
\*   attached_session.rs, session_write/placed_write.rs, scan_dispatch.rs,
\*   serving/multi.rs, statement_time.rs, txn.rs),
\* rust/crates/query (sections/read.rs, sections/read/operator_cases.rs, sections/query_witness.rs),
\* rust/crates/history (basis.rs), and rust/crates/tx (transact/outcome.rs).
EXTENDS Naturals, FiniteSets

CONSTANTS Sessions, MaxCut, MaxRetries

VARIABLES
  replicaState,  \* Replica/database serving lifecycle: "serving", "closing", "closed".
  replicaCut,    \* Monotonic applied cut published by the replica.
  refreshActive, \* Single coalesced view-cache refresh turn lock.
  sessState,     \* Per-session execution state.
  waitTarget,    \* Cut a waiting session expects before executing.
  placedCut,     \* Observed cut captured when the session placed or executed.
  retries,       \* Capture/re-resolution retry counter per session.
  timedOut       \* Whether statement_time or placement deadline elapsed.

vars == <<replicaState, replicaCut, refreshActive, sessState, waitTarget, placedCut, retries, timedOut>>

ReplicaStates == {"serving", "closing", "closed"}
SessStates == {"idle", "placed", "waiting_cut", "executing", "closing", "closed"}

\* The replica branches of AppliedProgress::changed, ReadCutProgress::changed
\* and wait_for_cut poll the watch before the timer. A final unread update
\* can satisfy the watch even after its sender has gone away.
ReplicaWake(ready, closed, expired) ==
  IF ready THEN "progress"
  ELSE IF closed THEN "closed"
  ELSE IF expired THEN "deadline"
  ELSE "pending"

\* All three readers saw position zero before the last sender closed at expiry.
\* With no loaded head or fault, only an end can satisfy wait_for_cut.
\* A feed notices a changed position or end, while a projected cut retries on every publication.
FinalReplicaPublication ==
  \A sent \in BOOLEAN :
    \A advanced, ended \in (IF sent THEN BOOLEAN ELSE {FALSE}) :
      LET position == IF advanced THEN 1 ELSE 0
          feed == ReplicaWake(<<position, ended>> # <<0, FALSE>>, TRUE, TRUE)
          direct == ReplicaWake(ended, TRUE, TRUE)
          projected == ReplicaWake(sent, TRUE, TRUE)
      IN <<feed, direct, projected>> =
           CASE ended -> <<"progress", "progress", "progress">>
             [] advanced /\ ~ended -> <<"progress", "closed", "progress">>
             [] sent /\ ~advanced /\ ~ended -> <<"closed", "closed", "progress">>
             [] ~sent -> <<"closed", "closed", "closed">>

\* changes_with_storage gives each poll_attachment its own applied watch.
\* An empty unbounded page waits until progress or the original deadline.
\* At expiry, closure prevents a final read unless a publication is still unseen.
\* The end flag can change without advancing the cut.
\* AppliedProgress::mark_seen records both fields before each read.
PollEmptyPage(pages, reader, cut, tick, ended, closed) ==
  LET page == pages[reader]
      published == <<cut, ended>>
      wake == ReplicaWake(published # page.seen, closed, tick >= page.due)
  IN IF ~page.waiting \/ wake = "pending" THEN pages
     ELSE IF wake = "closed" THEN [pages EXCEPT ![reader].waiting = FALSE]
     ELSE [pages EXCEPT ![reader].seen = published, ![reader].reads = @ + 1,
                        ![reader].waiting = tick < page.due]

\* Both readers marked cut zero before their first read.
\* Between zero and two advances coalesce while the younger reader reads.
\* Cancel it before or after it rechecks the head, then poll the older reader.
ChangePageIsolation ==
  \A cut \in 0..2, recheck \in BOOLEAN :
    LET start == [r \in 1..2 |-> [seen |-> <<0, FALSE>>, due |-> r + 1, reads |-> 1, waiting |-> TRUE]]
        first == IF recheck THEN PollEmptyPage(start, 2, cut, 1, FALSE, FALSE) ELSE start
        cancelled == [first EXCEPT ![2].waiting = FALSE]
        awake == PollEmptyPage(cancelled, 1, cut, 1, FALSE, FALSE)
        expectedReads == IF cut = 0 THEN 1 ELSE 2
        endSeen == PollEmptyPage(awake, 1, cut, 1, TRUE, FALSE)
    IN /\ first[2].reads = (IF recheck THEN expectedReads ELSE 1)
       /\ ~cancelled[2].waiting
       /\ cancelled[1] = start[1]
       /\ awake[1] = [seen |-> <<cut, FALSE>>, due |-> 2, reads |-> expectedReads, waiting |-> TRUE]
       /\ PollEmptyPage(awake, 1, cut, 1, FALSE, FALSE) = awake
       \* An early end wakes the survivor once. Repeating it cannot postpone expiry or mask closure.
       /\ endSeen = [awake EXCEPT ![1].seen = <<cut, TRUE>>, ![1].reads = @ + 1]
       /\ PollEmptyPage(endSeen, 1, cut, 1, TRUE, FALSE) = endSeen
       /\ PollEmptyPage(endSeen, 1, cut, 2, TRUE, FALSE) = [endSeen EXCEPT ![1].waiting = FALSE, ![1].reads = @ + 1]
       /\ PollEmptyPage(endSeen, 1, cut, 2, TRUE, TRUE) = [endSeen EXCEPT ![1].waiting = FALSE]
       /\ \A last \in cut..2, ended, closed \in BOOLEAN :
            LET done == PollEmptyPage(awake, 1, last, 2, ended, closed)
                finalReads == IF closed /\ last = cut /\ ~ended THEN expectedReads ELSE expectedReads + 1
            IN /\ done[1] = [seen |-> <<last, ended>>, due |-> 2, reads |-> finalReads, waiting |-> FALSE]
               /\ done[2] = cancelled[2]
               /\ PollEmptyPage(done, 2, last, 3, ended, closed) = done

\* Two followers share a registered selection and a single queued page.
\* Hub::drive services a simultaneous order for another selection first,
\* with credit available, leaving the page for the next stream poll.
DriveInterest(hub) ==
  IF hub.ordered THEN [hub EXCEPT !.ordered = FALSE, !.sent = @ + 1]
  ELSE IF hub.queued THEN [hub EXCEPT !.queued = FALSE, !.unread = {1, 2}]
  ELSE hub

\* Follower::advance looks again after acquiring the turn or hearing news.
\* A wait that finds its page consumes only its own copy and releases the turn.
AdvanceInterest(hub, seat) ==
  IF seat \in hub.unread
  THEN [hub EXCEPT !.unread = @ \ {seat}, !.answers[seat] = @ + 1,
                   !.driver = IF @ = seat THEN 0 ELSE @]
  ELSE IF hub.driver = 0 THEN [hub EXCEPT !.driver = seat]
  ELSE IF hub.driver = seat THEN DriveInterest(hub)
  ELSE hub

\* Drop the driver's pending wait or let it continue.
\* Either way both followers must see the page exactly once on the same stream.
InterestHandoff ==
  \A ordered, cancel, waiterFirst \in BOOLEAN :
    LET start == [driver |-> 1, ordered |-> ordered, sent |-> 0, queued |-> TRUE,
                  unread |-> {}, answers |-> [i \in 1..2 |-> 0]]
        waiting == AdvanceInterest(start, 2)
        next == IF cancel THEN AdvanceInterest([waiting EXCEPT !.driver = 0], 2) ELSE waiting
        owner == next.driver
        first == AdvanceInterest(next, owner)
        heard == IF ordered THEN AdvanceInterest(first, owner) ELSE first
        reader == IF waiterFirst THEN 3 - owner ELSE owner
        answered == AdvanceInterest(heard, reader)
        both == AdvanceInterest(answered, 3 - reader)
    IN /\ waiting = start
       /\ owner = (IF cancel THEN 2 ELSE 1)
       /\ first.queued = ordered
       /\ heard.sent = (IF ordered THEN 1 ELSE 0)
       /\ ~heard.queued
       /\ answered.driver = (IF waiterFirst THEN owner ELSE 0)
       /\ answered.unread = {3 - reader}
       /\ both.driver = 0 /\ both.unread = {}
       /\ both.answers = [i \in 1..2 |-> 1]
       /\ ~both.queued /\ ~both.ordered

\* Subscription::wait takes the first page from select_all. Subscription::woken
\* then polls each leg's buffered changes once, including the winning leg.
\* State::page advances a touched leg through the current shared cut.
TakeReady(batch, leg, cut) ==
  IF leg \in batch.unread
  THEN [batch EXCEPT !.unread = @ \ {leg}, !.touched = @ \cup {leg},
                     !.through = IF cut > @ THEN cut ELSE @]
  ELSE batch

\* Another driver publishes a second page after zero, one or both ready checks.
\* Only legs already checked can retain changes for the next wake.
SubscriptionGather ==
  \A page, later \in SUBSET (1..2), after \in 0..2 :
    \A winner \in page :
      LET start == [unread |-> page, touched |-> {}, through |-> 0]
          first == TakeReady(start, winner, 1)
          publish(b, n) == IF n = after THEN [b EXCEPT !.unread = @ \cup later] ELSE b
          one == TakeReady(publish(first, 0), 1, IF after = 0 THEN 2 ELSE 1)
          two == TakeReady(publish(one, 1), 2, IF after < 2 THEN 2 ELSE 1)
          done == publish(two, 2)
          passed == 1..after
          pending == later \cap passed
          next == [unread |-> done.unread, touched |-> {}, through |-> 0]
          again == TakeReady(TakeReady(next, 1, 2), 2, 2)
      IN /\ done.touched = page \cup (later \ passed)
         /\ done.through = (IF ((page \ {winner}) \cup later) \subseteq passed THEN 1 ELSE 2)
         /\ again.touched = pending
         /\ again.unread = {}

\* Subscription::wake_within stores the first touch and deadline on the subscription.
\* A caller may drop the wait between polls. The next poll uses the stored deadline.
\* Page numbers distinguish notices even when they touch the same selection.
WindowPoll(batch, tick, page) ==
  IF tick >= batch.due
  THEN [held |-> {}, due |-> batch.due, answer |-> batch.held, queued |-> page]
  ELSE [held |-> batch.held \cup page, due |-> batch.due, answer |-> {}, queued |-> {}]

\* After a second touch, poll again with another page before, at or after expiry.
\* Only the prefix polled strictly before expiry belongs to this answer.
SubscriptionWindow ==
  \A due \in 1..2 :
    \A middle \in 0..(due - 1) :
      \A last \in middle..3 :
        LET start == [held |-> {1}, due |-> due]
            merged == WindowPoll(start, middle, {2})
            next == WindowPoll(merged, last, {3})
            result == IF next.answer = {} THEN WindowPoll(next, due, {}) ELSE next
        IN /\ merged.answer = {} /\ merged.due = due
           /\ (next.answer = {}) <=> (last < due)
           /\ result.held = {}
           /\ result.answer \cup result.queued = {1, 2, 3}
           /\ result.answer \cap result.queued = {}
           /\ result.queued = (IF last < due THEN {} ELSE {3})

\* MultiFollower (client interests/rows.rs) has one queued page for each of two legs, named by its version, and 0
\* is none. MultiFollower::wait_first moves the page of the winner of select_all into its leg. The
\* dropped wait of the other leg leaves its page with the hub, and so does a dropped call.
WaitFirst(multi, leg) ==
  [multi EXCEPT !.pending[leg] = multi.queued[leg], !.queued[leg] = 0]

CoverLeg(multi, leg) == IF multi.pending[leg] = 0 THEN WaitFirst(multi, leg) ELSE multi

\* MultiFollower::drain_through tells the earliest version of every leg at once and keeps the rest.
DrainLegs(multi) ==
  LET here == {leg \in 1..2 : multi.pending[leg] > 0}
      least == CHOOSE leg \in here : \A other \in here : multi.pending[leg] <= multi.pending[other]
      through == multi.pending[least]
      told == {leg \in here : multi.pending[leg] = through}
  IN [multi EXCEPT !.pending = [leg \in 1..2 |-> IF leg \in told THEN 0 ELSE multi.pending[leg]],
                   !.after = through, !.told = @ \cup {<<leg, through>> : leg \in told}]

WholeCommitsAcrossLegs ==
  \A one, two \in 0..2, winner \in 1..2 :
    LET pages == <<one, two>>
        other == 3 - winner
        start == [queued |-> pages, pending |-> <<0, 0>>, after |-> 0, told |-> {}]
        won == WaitFirst(start, winner)
        first == DrainLegs(CoverLeg(won, other))
        last == IF first.pending = <<0, 0>> THEN first ELSE DrainLegs(first)
        sent == {<<leg, pages[leg]>> : leg \in {k \in 1..2 : pages[k] > 0}}
    IN pages[winner] > 0 =>
         /\ won.pending[winner] = pages[winner] /\ won.queued[other] = pages[other]
         /\ \A page \in sent : first.after <= page[2]
         /\ first.told = {page \in sent : page[2] = first.after}
         /\ last.told = sent /\ last.pending = <<0, 0>> /\ last.queued = <<0, 0>>

\* ViewSubscription::refresh_at (client interests/views.rs) polls the expiry before the feed. ViewSubscription::next
\* stores the floor before it reads, so a dropped read keeps it after the notice was consumed.
\* Floor 0 is the head. Rearming at the answer leaves every later change to the feed.
RefreshAt(view, expired, notice) ==
  IF view.reading THEN view
  ELSE IF expired THEN [view EXCEPT !.reading = TRUE, !.floor = view.version]
  ELSE IF notice > 0 THEN [view EXCEPT !.reading = TRUE, !.floor = notice, !.queued = 0]
  ELSE view

AnswerView(view, head) ==
  [view EXCEPT !.reading = FALSE, !.version = head, !.queued = IF @ > head THEN @ ELSE 0]

ViewRefresh ==
  \A change \in {0, 2, 3}, head \in 1..3, expired, dropped \in BOOLEAN :
    LET live == [reading |-> FALSE, floor |-> 0, version |-> 1, queued |-> change]
        woken == RefreshAt(live, expired, change)
        asked == IF dropped THEN RefreshAt(woken, FALSE, 0) ELSE woken
        answered == AnswerView(asked, head)
    IN /\ asked = woken
       /\ woken.reading <=> (expired \/ change > 0)
       /\ (woken.reading /\ expired) => woken.floor = 1
       \* The source answers at the floor or after it. The change is then in the answer or still owed.
       /\ (woken.reading /\ head >= woken.floor) =>
            (change = 0 \/ answered.version >= change \/ answered.queued = change)
       /\ (woken.reading /\ ~expired /\ head >= woken.floor) => answered.version >= change

\* HeadWatch::sample (client interests/views.rs) holds the hub's sample across the read. A watcher that waited for it
\* takes a sample of its own due time or later. A dropped, failed or regressed read leaves the last one.
SampleHead(hub, due, ends, head, finishes) ==
  IF hub.at >= due THEN hub
  ELSE IF finishes /\ head >= hub.cut THEN [at |-> ends, cut |-> head, reads |-> hub.reads + 1]
  ELSE [hub EXCEPT !.reads = @ + 1]

SharedHeadSample ==
  \A due, other, head \in 1..3, finishes \in BOOLEAN :
    LET start == [at |-> 0, cut |-> 2, reads |-> 0]
        first == SampleHead(start, due, 3, head, finishes)
        second == SampleHead(first, other, 4, 3, TRUE)
        kept == finishes /\ head >= 2
    IN /\ first.cut >= 2 /\ second.cut >= first.cut
       /\ (~kept => first.at = 0 /\ first.cut = 2)
       /\ second.reads = (IF kept THEN 1 ELSE 2)
       /\ second.at >= other

\* PoolFeed::poll_keepers (pool-feed commits.rs) asks both keepers and judges the replies in order. A gap has no selection.
\* Only a continuous page without a selected commit moves the position, and a move stays when the
\* wait around PoolFeed::until_due ends at the next await.
KeeperReplies == {"gap", "selected", "passed", "more", "refused"}

TakeReply(poll, keeper, reply) ==
  CASE reply \in {"gap", "selected"} -> [poll EXCEPT !.word = "due"]
    [] reply = "refused" -> poll
    [] OTHER -> [moved |-> poll.moved \cup {keeper},
                 word |-> IF poll.word \in {"due", "more"} THEN poll.word
                          ELSE IF reply = "more" THEN "more" ELSE "quiet"]

\* A due page ends the wait, more pages are asked for at once, and anything else waits for the next period.
NextPoll(word) ==
  CASE word = "due" -> "return" [] word = "more" -> "ask" [] word = "unanswered" -> "refuse" [] OTHER -> "sleep"

PoolPollOrder ==
  \A one, two \in KeeperReplies :
    LET start == [word |-> "unanswered", moved |-> {}]
        first == TakeReply(start, 1, one)
        both == TakeReply(first, 2, two)
        turned == TakeReply(TakeReply(start, 2, two), 1, one)
        replies == {one, two}
    IN /\ both = turned
       /\ first.moved \subseteq both.moved
       /\ \A keeper \in 1..2 :
            (keeper \in both.moved) <=> ((IF keeper = 1 THEN one ELSE two) \in {"passed", "more"})
       /\ (NextPoll(both.word) = "return") <=> (replies \cap {"gap", "selected"} # {})
       /\ (NextPoll(both.word) = "refuse") <=> (replies = {"refused"})
       /\ (NextPoll(both.word) = "ask") <=>
            ("more" \in replies /\ replies \cap {"gap", "selected"} = {})

TypeOK ==
  /\ replicaState \in ReplicaStates
  /\ replicaCut \in 0..MaxCut
  /\ refreshActive \in BOOLEAN
  /\ sessState \in [Sessions -> SessStates]
  /\ waitTarget \in [Sessions -> 0..MaxCut]
  /\ placedCut \in [Sessions -> 0..MaxCut]
  /\ retries \in [Sessions -> 0..MaxRetries]
  /\ timedOut \in [Sessions -> BOOLEAN]

Init ==
  /\ replicaState = "serving"
  /\ replicaCut = 0
  /\ refreshActive = FALSE
  /\ sessState = [s \in Sessions |-> "idle"]
  /\ waitTarget = [s \in Sessions |-> 0]
  /\ placedCut = [s \in Sessions |-> 0]
  /\ retries = [s \in Sessions |-> 0]
  /\ timedOut = [s \in Sessions |-> FALSE]

AdvanceReplicaCut ==
  /\ replicaState = "serving"
  /\ replicaCut < MaxCut
  /\ replicaCut' = replicaCut + 1
  /\ UNCHANGED <<replicaState, refreshActive, sessState, waitTarget, placedCut, retries, timedOut>>

StartViewRefresh ==
  /\ replicaState = "serving"
  /\ ~refreshActive
  /\ refreshActive' = TRUE
  /\ UNCHANGED <<replicaState, replicaCut, sessState, waitTarget, placedCut, retries, timedOut>>

FinishViewRefresh ==
  /\ refreshActive
  /\ refreshActive' = FALSE
  /\ UNCHANGED <<replicaState, replicaCut, sessState, waitTarget, placedCut, retries, timedOut>>

PlaceSession(s) ==
  /\ replicaState = "serving"
  /\ sessState[s] = "idle"
  /\ ~timedOut[s]
  /\ sessState' = [sessState EXCEPT ![s] = "placed"]
  /\ placedCut' = [placedCut EXCEPT ![s] = replicaCut]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, retries, timedOut>>

\* For changes_with_storage, poll_attachment marks the applied position before reading a page.
\* The case t = placedCut[s] + 1 represents waiting for an advance after an empty read.
\* The replica may already have advanced between PlaceSession and WaitForCut.
WaitForCut(s, t) ==
  /\ replicaState = "serving"
  /\ sessState[s] = "placed"
  /\ ~timedOut[s]
  /\ t \in 0..MaxCut
  /\ sessState' = [sessState EXCEPT ![s] = "waiting_cut"]
  /\ waitTarget' = [waitTarget EXCEPT ![s] = t]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, placedCut, retries, timedOut>>

CutSatisfied(s) ==
  /\ replicaState = "serving"
  /\ sessState[s] = "waiting_cut"
  /\ ~timedOut[s]
  /\ waitTarget[s] <= replicaCut
  /\ sessState' = [sessState EXCEPT ![s] = "executing"]
  /\ placedCut' = [placedCut EXCEPT ![s] = replicaCut]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, retries, timedOut>>

StartDirectExec(s) ==
  /\ replicaState = "serving"
  /\ sessState[s] = "placed"
  /\ ~timedOut[s]
  /\ sessState' = [sessState EXCEPT ![s] = "executing"]
  /\ placedCut' = [placedCut EXCEPT ![s] = replicaCut]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, retries, timedOut>>

RetryCaptureRound(s) ==
  /\ replicaState = "serving"
  /\ sessState[s] = "executing"
  /\ ~timedOut[s]
  /\ retries[s] < MaxRetries
  /\ retries' = [retries EXCEPT ![s] = @ + 1]
  /\ placedCut' = [placedCut EXCEPT ![s] = replicaCut]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, sessState, waitTarget, timedOut>>

FinishExec(s) ==
  /\ sessState[s] = "executing"
  /\ sessState' = [sessState EXCEPT ![s] = "closing"]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, placedCut, retries, timedOut>>

StatementTimeout(s) ==
  /\ sessState[s] \in {"placed", "waiting_cut", "executing"}
  /\ ~timedOut[s]
  /\ timedOut' = [timedOut EXCEPT ![s] = TRUE]
  /\ sessState' = [sessState EXCEPT ![s] = "closing"]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, placedCut, retries>>

AbortOnReplicaClose(s) ==
  /\ replicaState # "serving"
  /\ sessState[s] \in {"placed", "waiting_cut", "executing"}
  /\ sessState' = [sessState EXCEPT ![s] = "closing"]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, placedCut, retries, timedOut>>

CloseSession(s) ==
  /\ sessState[s] = "closing"
  /\ sessState' = [sessState EXCEPT ![s] = "closed"]
  /\ UNCHANGED <<replicaState, replicaCut, refreshActive, waitTarget, placedCut, retries, timedOut>>

BeginReplicaClose ==
  /\ replicaState = "serving"
  /\ replicaState' = "closing"
  /\ UNCHANGED <<replicaCut, refreshActive, sessState, waitTarget, placedCut, retries, timedOut>>

FinishReplicaClose ==
  /\ replicaState = "closing"
  /\ ~refreshActive
  /\ \A s \in Sessions : sessState[s] \in {"idle", "closed"}
  /\ replicaState' = "closed"
  /\ UNCHANGED <<replicaCut, refreshActive, sessState, waitTarget, placedCut, retries, timedOut>>

Next ==
  \/ AdvanceReplicaCut
  \/ StartViewRefresh
  \/ FinishViewRefresh
  \/ BeginReplicaClose
  \/ FinishReplicaClose
  \/ (\E s \in Sessions :
        \/ PlaceSession(s)
        \/ (\E t \in 0..MaxCut : WaitForCut(s, t))
        \/ CutSatisfied(s)
        \/ StartDirectExec(s)
        \/ RetryCaptureRound(s)
        \/ FinishExec(s)
        \/ StatementTimeout(s)
        \/ AbortOnReplicaClose(s)
        \/ CloseSession(s))

Spec ==
  /\ Init
  /\ [][Next]_vars
  /\ WF_vars(FinishViewRefresh)
  /\ \A s \in Sessions : WF_vars(AbortOnReplicaClose(s) \/ CloseSession(s))
  /\ WF_vars(FinishReplicaClose)

\* StatementTime::run_step, as in RTDB.Transaction.StatementTime.
\* The timer is polled first. Cancellation leaves the pinned step to settle.
StatementPoll(mode, timer, result) ==
  LET nextMode == IF mode = "racing" /\ timer THEN "cancelled" ELSE mode
  IN IF result = "pending" THEN [mode |-> nextMode, answer |-> <<>>]
     ELSE [mode |-> "done", answer |-> <<result, nextMode = "cancelled">>]

StatementSettlement ==
  \A timer \in BOOLEAN, later \in BOOLEAN, result \in {"success", "error", "unknown"} :
    LET waiting == StatementPoll("racing", TRUE, "pending")
    IN /\ waiting = [mode |-> "cancelled", answer |-> <<>>]
       /\ StatementPoll(waiting.mode, later, "pending") = waiting
       /\ StatementPoll(waiting.mode, later, result).answer = <<result, TRUE>>
       /\ StatementPoll("racing", timer, result).answer = <<result, timer>>
       /\ StatementPoll("unbounded", timer, result).answer = <<result, FALSE>>

\* Safety invariants.
PlacedCutWithinReplica ==
  \A s \in Sessions : placedCut[s] <= replicaCut

TimeoutStopsWork ==
  \A s \in Sessions : timedOut[s] => sessState[s] \in {"closing", "closed"}

ClosedReplicaHasNoWork ==
  replicaState = "closed" =>
    (~refreshActive /\ \A s \in Sessions : sessState[s] \in {"idle", "closed"})

RetriesBounded ==
  \A s \in Sessions : retries[s] <= MaxRetries

\* Temporal safety & liveness properties.
ReplicaCutMonotone ==
  [][replicaCut' >= replicaCut]_vars

\* A cut wake captures the published position, including advances that coalesced during the wait.
\* A timeout or close may end the wait instead.
CutWakeUsesPublishedPosition ==
  [][\A s \in Sessions :
       (sessState[s] = "waiting_cut" /\ sessState'[s] = "executing") =>
         (waitTarget[s] <= placedCut'[s] /\ placedCut'[s] = replicaCut)]_vars

\* Progress published during a page read must also wake a later wait.
\* Require fair polling of a ready watch only for this property.
\* Neither another publication nor a timeout is required.
ReachedCutEndsWait ==
  \A s \in Sessions :
    WF_vars(CutSatisfied(s)) =>
      ((sessState[s] = "waiting_cut" /\ waitTarget[s] <= replicaCut)
        ~> (sessState[s] \in {"executing", "closing", "closed"}))

TimedOutSessionCloses ==
  \A s \in Sessions : timedOut[s] ~> (sessState[s] = "closed")

ReplicaCloseCompletes ==
  (replicaState = "closing") ~> (replicaState = "closed")
=============================================================================
