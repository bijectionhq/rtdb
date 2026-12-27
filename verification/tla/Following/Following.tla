------------------------------ MODULE Following ------------------------------
\* A pool feed subscription: FeedSubscription::run in rust/crates/cell/src/pool_feed.rs.
\* FollowingTransitions is written by the step that ships (following.rs).
EXTENDS Naturals, FollowingTransitions

CONSTANT Defect
\* owed: a page that tells the subscriber something was read and has not reached it.
\* row: the refusals since a page was last taken in, as the keeper counts them.
VARIABLES core, cancelled, owed, row

vars == <<core, cancelled, owed, row>>
Drive == INSTANCE ExclusiveDrive

Init == Drive!Init /\ cancelled = FALSE /\ owed = FALSE /\ row = 0

Cancel == ~cancelled /\ cancelled' = TRUE /\ UNCHANGED <<core, owed, row>>

HearCancel ==
  /\ cancelled /\ Defect # "deaf"
  /\ Drive!Hear("cancellation", [kind |-> "cancelled"], {"cancellation"})
  /\ UNCHANGED <<cancelled, owed, row>>

\* A cancellation that is ready goes before the answer of an act that hears it.
Answers == Defect = "deaf" \/ ~(cancelled /\ Drive!Listens("cancellation"))

Read ==
  \E tells, caught_up \in BOOLEAN :
    /\ Drive!Answer("read", [kind |-> "page", tells |-> tells, caught_up |-> caught_up])
    /\ owed' = tells
    /\ row' = IF tells \/ caught_up THEN row ELSE 0
    /\ UNCHANGED cancelled

Deliver ==
  \E more \in BOOLEAN :
    /\ Drive!Answer("deliver", [kind |-> "delivered", more |-> more])
    /\ owed' = FALSE
    /\ row' = IF more /\ Drive!Is.phase = "delivering" THEN 0 ELSE row
    /\ UNCHANGED cancelled

Wait == Drive!Answer("wait", [kind |-> "waited"]) /\ row' = 0 /\ UNCHANGED <<cancelled, owed>>
Pause == Drive!Answer("pause", [kind |-> "paused"]) /\ UNCHANGED <<cancelled, owed, row>>

Refuse ==
  /\ \E act \in {"read", "wait"} : Drive!Answer(act, [kind |-> "refused"])
  /\ row' = row + 1 /\ UNCHANGED <<cancelled, owed>>

Break ==
  /\ \E act \in {"read", "wait"} : Drive!Answer(act, [kind |-> "broken"])
  /\ UNCHANGED <<cancelled, owed, row>>

\* Control: the page is thrown away, as if it told nothing.
Lose ==
  /\ Defect = "loses"
  /\ Drive!Answer("read", [kind |-> "page", tells |-> FALSE, caught_up |-> TRUE])
  /\ owed' = TRUE /\ UNCHANGED <<cancelled, row>>

Turn == HearCancel \/ (Answers /\ (Read \/ Deliver \/ Wait \/ Pause \/ Refuse \/ Break \/ Lose))
Next == Cancel \/ Turn

\* Every act answers at some time, a subscriber's delivery too.
Spec == Init /\ [][Next]_vars /\ WF_vars(Turn)

\* A subscription asks no more while a page that tells something waits.
DeliveredFirst == owed => Drive!Acts = {"deliver"}
\* The exporting test allows three refusals in a row.
GivesUp == row <= 3 /\ (row = 3 => Drive!Ended)
CancelEnds == cancelled ~> Drive!Ended
=============================================================================
