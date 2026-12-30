------------------------ MODULE WriterBackground ------------------------
\* RTDB.Writer.Background. Independent projections of writer operations.
\* A step of one projection leaves the others unchanged.
EXTENDS Naturals, Sequences

VARIABLES timer, worker, owner, phase
vars == <<timer, worker, owner, phase>>

\* applied_watch.rs::changed, including the last unseen value before closure.
Wake(unseen, closed, due) ==
  IF unseen THEN "change" ELSE IF closed THEN "closed" ELSE IF due THEN "timeout" ELSE "wait"

\* home_log.rs::send runs the first poll on the caller's task.
Send(closed, pending) ==
  IF closed THEN <<>> ELSE
    <<"reserve", "poll">> \o (IF pending THEN <<"detach">> ELSE <<>>) \o <<"observe", "release", "notify">>

\* writer/append.rs::observe, with the answer fence sampled after commit.
Observe(landing, due, admitted) ==
  CASE landing = "pending" -> IF due THEN "closeUnknown" ELSE "wait"
    [] landing = "commit" -> IF admitted THEN "ack" ELSE "unknown"
    [] OTHER -> landing

\* flush.rs::page_cache and fork/import.rs::import_image.
Cache(path) ==
  LET fresh == <<"allocate", "spawn", "expose">> IN
  CASE path = "database" -> fresh
    [] path = "staged" -> <<"stage">> \o fresh \o <<"replay", "project">>
    [] OTHER -> <<>>

\* writer.rs::wait_for_reorder. Sample the clock again after the biased poll.
Reorder(u,c,lapse,deadline,poll,after) ==
  LET cap == IF lapse < deadline THEN lapse ELSE deadline
      signal == Wake(u,c,cap <= poll)
  IN IF signal = "wait" THEN "waiting"
     ELSE IF signal = "closed" \/ after >= deadline THEN "refused" ELSE "retry"

ReorderOrder ==
  \A u,c \in BOOLEAN, lapse,deadline,poll \in 0..2 : \A after \in poll..2 :
    LET r == Reorder(u,c,lapse,deadline,poll,after)
    IN /\ (r = "retry") <=> (after < deadline /\ (u \/ (~c /\ lapse <= poll)))
       /\ (~u /\ c => r = "refused")
       /\ (u /\ after >= deadline => r = "refused")

\* writer.rs::await_pair. Both select winners are possible at the deadline.
Pair(entered,due,chooseTimer,fifo) ==
  IF entered /\ Len(fifo) > 0 /\ ~(due /\ chooseTimer)
  THEN [slot |-> <<Head(fifo)>>, rest |-> Tail(fifo)]
  ELSE [slot |-> <<>>, rest |-> fifo]

PairOrder ==
  \A e,d,t,delivered \in BOOLEAN, q \in {<<>>, <<"other","write">>, <<"write","other">>} :
    LET result == Pair(e,d,t,q)
        armed == result.slot = <<"write">> /\ delivered
    IN /\ result.slot \o result.rest = q
       /\ Len(result.slot) <= 1
       /\ (~e \/ (d /\ t) => result.rest = q)
       /\ (e /\ ~(d /\ t) /\ q # <<>> => Len(result.slot) = 1)
       /\ (armed <=> (e /\ ~(d /\ t) /\ delivered /\ q = <<"write","other">>))

\* pipeline/erasure/hold.rs::poll_stream, RTDB.Writer.Background.HoldPoll.poll.
\* covered and live refer to the lease sampled before the state read.
HoldPoll(leaseOK, state, tipOK, covered, live) ==
  IF ~leaseOK THEN [reads |-> <<"lease">>, answer |-> "failed"]
  ELSE LET base == <<"lease","state">>
       IN IF state = "writing"
          THEN [reads |-> Append(base,"tip"),
                answer |-> IF ~tipOK THEN "failed" ELSE IF covered THEN "read"
                           ELSE IF live THEN "retryLive" ELSE "retryIdle"]
          ELSE [reads |-> base,
                answer |-> CASE state = "failed" -> "failed"
                             [] state = "missing" -> "fenced"
                             [] state = "parked" -> "read"
                             [] OTHER -> "ended"]

HoldPollOrder ==
  \A ok,tipOK,covered,live \in BOOLEAN,
     s \in {"failed","missing","parked","closed","lost","writing"} :
    LET p == HoldPoll(ok,s,tipOK,covered,live)
        sampled == ok /\ s = "writing" /\ tipOK
    IN /\ (p.reads = <<"lease">> <=> ~ok)
       /\ (p.reads = <<"lease","state">> <=> ok /\ s # "writing")
       /\ (p.reads = <<"lease","state","tip">> <=> ok /\ s = "writing")
       /\ (p.answer = "read" <=> (ok /\ s = "parked") \/ (sampled /\ covered))
       /\ (p.answer = "ended" <=> ok /\ s \in {"closed","lost"})
       /\ (p.answer = "fenced" <=> ok /\ s = "missing")
       /\ (p.answer = "retryLive" <=> sampled /\ ~covered /\ live)
       /\ (p.answer = "retryIdle" <=> sampled /\ ~covered /\ ~live)
       /\ (p.answer = "failed" <=> ~ok \/ s = "failed" \/ (s = "writing" /\ ~tipOK))

PollOrder ==
  /\ HoldPollOrder
  /\ ReorderOrder
  /\ PairOrder
  /\ \A u,c,d \in BOOLEAN :
       /\ (Wake(u,c,d) = "timeout") <=> (d /\ ~u /\ ~c)
       /\ (u => Wake(u,c,d) = "change")
       /\ (~u /\ c => Wake(u,c,d) = "closed")
  /\ Send(TRUE, TRUE) = <<>>
  /\ \A p \in BOOLEAN :
       LET s == Send(FALSE,p) IN
       /\ s[2] = "poll"
       /\ (p <=> s[3] = "detach")
       /\ SubSeq(s, Len(s)-2, Len(s)) = <<"observe", "release", "notify">>
  /\ \A a \in BOOLEAN, l \in {"pending","commit","refused","rolled","unknown"} :
       /\ (Observe(l, timer = "expired", a) = "closeUnknown") <=> (l = "pending" /\ timer = "expired")
       /\ (Observe(l, timer = "expired", a) = "ack") <=> (l = "commit" /\ a)
  /\ Cache("existing") = <<>> /\ Cache("rejected") = <<>>
  /\ Cache("database") = <<"allocate", "spawn", "expose">>
  /\ Cache("staged") = <<"stage", "allocate", "spawn", "expose", "replay", "project">>

Init == timer = "waiting" /\ worker = FALSE /\ owner = "none" /\ phase = "idle"

\* writer/leave.rs::overdue. A positive ask arms a fresh two-tick wait.
\* A reset can win on the last tick too. A disconnected waiter parks.
Leave ==
  /\ UNCHANGED <<worker, owner, phase>>
  /\ \/ timer = "waiting" /\ timer' = "armed"
     \/ timer = "armed" /\ timer' = "last"
     \/ timer = "last" /\ timer' = "expired"
     \/ timer \in {"armed","last"} /\ timer' = "waiting"
     \/ timer \in {"waiting","armed","last"} /\ timer' = "parked"

\* cut_evidence.rs::archive_full_packs starts only on a full pack.
\* kept_packets.rs::archive_owed shares one lock with foreground short packs.
Archive ==
  /\ UNCHANGED timer
  /\ \/ /\ ~worker /\ worker' = TRUE /\ UNCHANGED <<owner,phase>>
     \/ /\ owner = "none" /\ owner' \in (IF worker THEN {"full","short"} ELSE {"short"})
        /\ phase' = "snapshot" /\ UNCHANGED worker
     \/ /\ phase = "snapshot" /\ phase' = "certified" /\ UNCHANGED <<owner,worker>>
     \/ /\ phase = "certified" /\ phase' = "keys" /\ UNCHANGED <<owner,worker>>
     \/ /\ phase = "keys" /\ phase' = "indexed" /\ UNCHANGED <<owner,worker>>
     \* Completion, cancellation or error releases the lock, allowing a retry.
     \/ /\ owner # "none" /\ owner' = "none" /\ phase' = "idle"
        /\ worker' = (worker /\ owner # "full")

Next == Leave \/ Archive
Spec == Init /\ [][Next]_vars
Ownership ==
  /\ (owner = "none") <=> (phase = "idle")
  /\ (owner = "full" => worker)
Ordering == [][
  /\ (timer' = "expired" => timer \in {"last","expired"})
  /\ (owner # "none" => owner' \in {owner,"none"})
  /\ (phase' = "indexed" => phase \in {"keys","indexed"})
  ]_vars
=========================================================================
