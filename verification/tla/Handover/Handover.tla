------------------------------ MODULE Handover ------------------------------
\* One database from its writer to the next one: what the writer commits, what it tells its callers, and who takes the log.
\* The old writer is composed of what ships: its turns (writer/turns.rs), what a burst sends, sends again and tells
\* (submission/burst_step.rs), and its recovery after an unknown append (recovery.rs::recover_prefix).
\*
\* The log is Logkeeper's contract and no more. A frame arrives only behind the one before it and only in an open segment.
\* A fence closes the segment at an end that keeps every frame a quorum holds and MAY keep one that fewer members hold.
\* A refusal is certain, and a lost reply tells nothing.
\*
\* A burst takes its events here in ANY order. What holds here does not depend on the order in which `burst` listens.
EXTENDS Naturals, Sequences, TurnsTransitions, BurstDecisions

\* Count: how many client writes there are. Most: how many submissions one burst takes in (Intake::over).
CONSTANTS Count, Most, Defect

\* core: the state of the turns. ready: the sources that are ready. filed: a control waits for the next turn.
\* work: what the dispatched submission is at. burst: its groups, one write each. recovery: where a recovery stands.
\* serving: the old writer has not been withdrawn. next: the position of its next frame.
VARIABLES core, ready, filed, work, burst, recovery, serving, next
\* wire: the frames that can still arrive. log: the writes that a member may hold. sure: how many of them a quorum holds.
\* owner: whose appends the log takes.
VARIABLES wire, log, sure, owner
\* taken: how many writes were submitted. told: the answer to each. move: the planned handover. retried: the writes that a
\* client sent again to the next writer.
VARIABLES taken, told, move, retried

writer == <<core, ready, filed, work, burst, recovery, serving, next>>
logged == <<wire, log, sure, owner>>
clients == <<taken, told, move, retried>>
vars == <<writer, logged, clients>>

Drive == INSTANCE ExclusiveDrive

Writes == 1..Count
Range(sequence) == {sequence[i] : i \in DOMAIN sequence}
Empty == [staged |-> <<>>, flight |-> <<>>, gate |-> "none", resent |-> FALSE, admitted |-> 0]

RecoveryStart == "settle"

Init ==
  /\ Drive!Init /\ ready = {} /\ filed = FALSE /\ work = "none" /\ burst = Empty /\ recovery = RecoveryStart
  /\ serving = TRUE /\ next = 1
  /\ wire = {} /\ log = <<>> /\ sure = 0 /\ owner = "old"
  /\ taken = 0 /\ told = [w \in Writes |-> "nothing"] /\ move = "unasked" /\ retried = {}

-----------------------------------------------------------------------------
\* The log.

Arrive ==
  /\ owner = "old"
  /\ \E f \in wire : f.at = Len(log) + 1 /\ log' = Append(log, f.write) /\ wire' = wire \ {f}
  /\ UNCHANGED <<sure, owner, writer, clients>>
Secure == owner = "old" /\ sure < Len(log) /\ sure' = sure + 1 /\ UNCHANGED <<wire, log, owner, writer, clients>>
\* Every member refused the frame, so it never arrives.
Refuse == \E f \in wire : wire' = wire \ {f} /\ UNCHANGED <<log, sure, owner, writer, clients>>

\* A fence closes the segment. What was on its way there is refused.
Close(to) ==
  /\ \E end \in sure..Len(log) : log' = SubSeq(log, 1, end) /\ sure' = end
  /\ wire' = {} /\ owner' = to

InLog(f) == f.at <= Len(log) /\ log[f.at] = f.write
Gone(f) == f \notin wire /\ ~InLog(f)

-----------------------------------------------------------------------------
\* The clients, and the next writer.

\* Submissions never need to cease.
Submit == "input" \notin ready /\ ready' = ready \cup {"input"}
  /\ UNCHANGED <<core, filed, work, burst, recovery, serving, next, logged, clients>>
Ask == move = "unasked" /\ move' = "asked" /\ ready' = ready \cup {"controls"}
  /\ UNCHANGED <<core, filed, work, burst, recovery, serving, next, logged, taken, told, retried>>

\* The next writer takes the log, after a handover or because it finds the old one gone. The old one may still run.
Seize == owner # "new" /\ Close("new") /\ UNCHANGED <<writer, clients>>
\* A write that the log holds is answered from its receipt.
Retry ==
  /\ owner = "new"
  /\ \E w \in Writes \ retried :
       /\ told[w] \in {"not_applied", "may_have_applied"} /\ retried' = retried \cup {w}
       /\ IF w \in Range(log) THEN UNCHANGED <<log, sure>> ELSE log' = Append(log, w) /\ sure' = Len(log) + 1
  /\ UNCHANGED <<wire, owner, taken, told, move, writer>>

-----------------------------------------------------------------------------
\* The turns of the old writer.

Plan ==
  /\ IF filed
       THEN Drive!Answer("plan", [kind |-> "queued"]) /\ work' = "move"
       ELSE /\ Drive!Answer("plan", [kind |-> "planned", gates |-> [cut |-> "idle", pressure |-> FALSE, seed_due |-> FALSE]])
            /\ UNCHANGED work
  /\ filed' = FALSE /\ UNCHANGED <<ready, burst, recovery, serving, next, logged, clients>>

\* The defect hears a control only while no submission is ready.
Seen == IF Defect = "queue-first" /\ "input" \in ready THEN ready \ {"controls"} ELSE ready

HearControl ==
  /\ "controls" \in Seen /\ Drive!Hear("controls", [kind |-> "control"], Seen)
  /\ ready' = ready \ {"controls"} /\ filed' = TRUE
  /\ UNCHANGED <<work, burst, recovery, serving, next, logged, clients>>

\* A submission that needs no append is a read, a refusal, or a write whose receipt is kept.
HearInput ==
  /\ "input" \in ready /\ Drive!Hear("input", [kind |-> "submission"], Seen) /\ ready' = ready \ {"input"}
  /\ \/ work' = "ends" /\ UNCHANGED <<burst, taken, told>>
     \/ /\ taken < Count /\ taken' = taken + 1
        /\ IF serving
             THEN /\ work' = "burst" /\ burst' = [Empty EXCEPT !.staged = <<taken + 1>>, !.admitted = 1]
                  /\ UNCHANGED told
             ELSE work' = "ends" /\ told' = [told EXCEPT ![taken + 1] = "not_applied"] /\ UNCHANGED burst
  /\ UNCHANGED <<filed, recovery, serving, next, logged, move, retried>>

Return == Drive!Answer("dispatch", [kind |-> "done"]) /\ work' = "none"
Ends == work = "ends" /\ Return /\ UNCHANGED <<ready, filed, burst, recovery, serving, next, logged, clients>>
\* The writer fences its own segment and leaves (SeatLifecycle::fence_for_move).
Move ==
  /\ work = "move" /\ Return /\ move' = "done" /\ serving' = FALSE
  /\ IF owner = "old" THEN Close("nobody") ELSE UNCHANGED logged
  /\ UNCHANGED <<ready, filed, burst, recovery, next, taken, told, retried>>

-----------------------------------------------------------------------------
\* A burst.

Bursts == work = "burst"
Flying == burst.flight # <<>>
MaySend == \E s \in Sends : s.gate = burst.gate /\ s.in_flight = Len(burst.flight) /\ s.sends

Take ==
  /\ Bursts /\ Flying /\ "input" \in ready /\ ~filed /\ burst.gate # "drain"
  /\ burst.admitted < Most \/ Defect = "endless-burst"
  /\ ready' = ready \ {"input"}
  /\ LET admitted == IF Defect = "endless-burst" THEN burst.admitted ELSE burst.admitted + 1 IN
       \/ burst' = [burst EXCEPT !.admitted = admitted] /\ UNCHANGED taken
       \/ /\ taken < Count /\ taken' = taken + 1
          /\ burst' = [burst EXCEPT !.admitted = admitted, !.staged = Append(@, taken + 1)]
  /\ UNCHANGED <<core, filed, work, recovery, serving, next, logged, told, move, retried>>

HearInBurst ==
  /\ Bursts /\ Flying /\ "controls" \in ready /\ ready' = ready \ {"controls"} /\ filed' = TRUE
  /\ UNCHANGED <<core, work, burst, recovery, serving, next, logged, clients>>

Send ==
  /\ Bursts /\ burst.staged # <<>> /\ MaySend
  /\ LET frame == [write |-> Head(burst.staged), at |-> next] IN
       /\ wire' = wire \cup {frame} /\ next' = next + 1
       /\ burst' = [burst EXCEPT !.staged = Tail(@), !.flight = Append(@, frame), !.gate = IF @ = "none" THEN "open" ELSE @]
  /\ UNCHANGED <<core, ready, filed, work, recovery, serving, log, sure, owner, clients>>

\* The seat takes no further group now (BurstStage::on_send_busy, on_send_refused).
Hold ==
  /\ Bursts /\ Flying /\ burst.staged # <<>> /\ MaySend
  /\ \E gate \in {"busy", "drain"} : burst' = [burst EXCEPT !.gate = gate]
  /\ UNCHANGED <<core, ready, filed, work, recovery, serving, next, logged, clients>>

Land ==
  /\ Bursts /\ Flying
  /\ LET frame == Head(burst.flight) IN
       /\ InLog(frame) /\ (frame.at <= sure \/ Defect = "early-ack")
       /\ told' = [told EXCEPT ![frame.write] = "committed"]
  /\ \E l \in Landings : l.gate = burst.gate /\ l.remaining = Len(burst.flight) - 1
       /\ burst' = [burst EXCEPT !.flight = Tail(@), !.gate = l.to]
  /\ UNCHANGED <<core, ready, filed, work, recovery, serving, next, logged, taken, move, retried>>

\* The oldest group failed, and every group behind it with it. The sender knows that a group is absent only by a refusal.
Possible(ends) ==
  /\ Len(ends) = Len(burst.flight)
  /\ \A i \in DOMAIN ends : ends[i] # "may_hold" => Gone(burst.flight[i]) \/ Defect = "timeout-is-refusal"
Effect(end) == (CHOOSE t \in Told : t.end = end).effect

Fail ==
  /\ Bursts /\ Flying
  /\ \E f \in Failures : f.resent = burst.resent /\ Possible(f.ends) /\
       IF f.again
         \* The same frames go again, at their positions.
         THEN /\ wire' = wire \cup Range(burst.flight)
              /\ burst' = [burst EXCEPT !.resent = TRUE, !.gate = "open"]
              /\ UNCHANGED <<work, recovery, next, told>>
         \* What was never sent is withdrawn. Where nothing is held, the writer goes on at the position that failed.
         ELSE /\ told' = [w \in Writes |->
                   IF \E i \in DOMAIN f.ends : burst.flight[i].write = w
                     THEN Effect(f.ends[CHOOSE i \in DOMAIN f.ends : burst.flight[i].write = w])
                   ELSE IF w \in Range(burst.staged) THEN "not_applied" ELSE told[w]]
              /\ burst' = Empty /\ UNCHANGED wire
              /\ IF f.none_held
                   THEN work' = "ends" /\ next' = Head(burst.flight).at /\ UNCHANGED recovery
                   ELSE work' = "recovers" /\ recovery' = RecoveryStart /\ UNCHANGED next
  /\ UNCHANGED <<core, ready, filed, serving, log, sure, owner, taken, move, retried>>

BurstEnds ==
  /\ Bursts /\ ~Flying /\ burst.staged = <<>> /\ Return /\ burst' = Empty
  /\ UNCHANGED <<ready, filed, recovery, serving, next, logged, clients>>

-----------------------------------------------------------------------------
\* The recovery after an unknown append (recovery.rs::recover_prefix: settle_claims -> require_current + tip -> serve/withdraw).

Recovers(asked) == work = "recovers" /\ recovery = asked

\* Settles unknown appends via the scoped log seat (`settle_claims`): closes/rolls the segment or confirms quorum, else fenced.
SettleAppend ==
  /\ Recovers("settle")
  /\ \/ owner = "old" /\ Close("old") /\ recovery' = "read_head"
     \/ owner = "old" /\ wire = {} /\ sure = Len(log) /\ next = sure + 1 /\ recovery' = "read_head" /\ UNCHANGED logged
     \/ owner # "old" /\ recovery' = "withdraw" /\ UNCHANGED logged
  /\ UNCHANGED <<core, ready, filed, work, burst, serving, next, clients>>
\* Checks the writer still owns the log (`require_current`) and reads the tip (`tip`).
ReadHead ==
  /\ Recovers("read_head")
  /\ IF owner = "old" THEN recovery' = "proceed" /\ next' = sure + 1 ELSE recovery' = "withdraw" /\ UNCHANGED next
  /\ UNCHANGED <<core, ready, filed, work, burst, serving, logged, clients>>
Recovered ==
  /\ Recovers("proceed") \/ Recovers("withdraw")
  /\ work' = "ends" /\ serving' = (recovery = "proceed")
  /\ UNCHANGED <<core, ready, filed, burst, recovery, next, logged, clients>>

-----------------------------------------------------------------------------
Turn ==
  \/ Plan \/ HearControl \/ HearInput \/ Ends \/ Move
  \/ Take \/ HearInBurst \/ Send \/ Hold \/ Land \/ Fail \/ BurstEnds
  \/ SettleAppend \/ ReadHead \/ Recovered
Next == Arrive \/ Secure \/ Refuse \/ Submit \/ Ask \/ Seize \/ Retry \/ Turn

\* Only the old writer's own progress is fair. Nothing says that the log ever answers, or that a next writer comes.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn)

\* What a caller was told is true, whoever owns the log.
CommittedIsKept == \A w \in Writes : told[w] = "committed" => w \in Range(SubSeq(log, 1, sure))
RefusedIsAbsent == \A w \in Writes \ retried : told[w] = "not_applied" => w \notin Range(log)
AppliedOnce == \A i, j \in DOMAIN log : log[i] = log[j] => i = j
\* A recovery asks for nothing that this model does not do.
RecoveryIsKnown == work = "recovers" => recovery \in {"settle", "read_head", "proceed", "withdraw"}

HandoverIsHeard == move = "asked" ~> move = "done"
WritesAreAnswered == \A w \in Writes : taken >= w ~> told[w] # "nothing"
=============================================================================
