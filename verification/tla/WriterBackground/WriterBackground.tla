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

PollOrder ==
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
  /\ \/ /\ ~worker /\ worker' /\ UNCHANGED <<owner,phase>>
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
