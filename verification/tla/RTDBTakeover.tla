--------------------------- MODULE RTDBTakeover ----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS Mode, Scenario, Control, MaxEpoch, MaxHead, MaxTime, Quiet, Window, Drain

Writers == {"left", "right"}
Nobody == "nobody"
Preferred == "right"
RecordPositions == 1..MaxHead
Epochs == 0..MaxEpoch

VARIABLES journal, authority, nodes, acknowledged, sealed, clock, lease
vars == <<journal, authority, nodes, acknowledged, sealed, clock, lease>>

LogHead == Len(journal)
Max(a, b) == IF a >= b THEN a ELSE b
LastStamp == IF LogHead = 0 THEN 0 ELSE journal[LogHead].stamp

GuardPermits(previousStamp) ==
    /\ Mode = "Kafka" \/ Control = "unguarded-default" \/ authority.holder = Nobody
       \/ authority.custody \/ clock >= authority.touched + Quiet
    /\ Control # "fence-last-stamp" \/ clock > previousStamp
Node(phase, seen, cover, applied) ==
    [phase |-> phase, seen |-> seen, cover |-> cover, applied |-> applied,
     installed |-> 0, pending |-> 0, readMin |-> 0, readCut |-> 0, reading |-> FALSE]

Init ==
    /\ journal = <<>>
    /\ authority = [epoch |-> 0, holder |-> Nobody, custody |-> FALSE,
                     touched |-> 0, ended |-> FALSE]
    /\ nodes = [w \in Writers |-> Node("follower", 0, 0, 0)]
    /\ acknowledged = {}
    /\ sealed = {}
    /\ clock = 0
    /\ lease = [closed |-> FALSE, observed |-> 0, published |-> FALSE,
                  request |-> 0, renewal |-> "idle", selected |-> FALSE, valid |-> FALSE,
                  held |-> FALSE, oldPresent |-> TRUE, late |-> FALSE, restarted |-> FALSE]

Tick ==
    /\ clock < MaxTime
    /\ clock' = clock + 1
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, lease>>

Claim(w) ==
    LET e == 1 + Max(nodes[w].seen, authority.epoch) IN
    /\ e \in Epochs
    /\ ~authority.ended
    /\ nodes[w].phase = "follower"
    /\ Scenario # "progress" \/ (w = Preferred /\ authority.holder = Nobody)
    /\ GuardPermits(LastStamp)
    /\ authority' = [epoch |-> e, holder |-> w, custody |-> FALSE,
                      touched |-> clock, ended |-> FALSE]
    /\ sealed' = sealed \cup {[epoch |-> e, cover |-> LogHead,
        quiet |-> Mode # "Multi" \/ authority.holder = Nobody \/ authority.custody
                  \/ clock >= authority.touched + Quiet]}
    /\ nodes' = [nodes EXCEPT ![w] =
        Node(IF Control = "serve-before-catchup" THEN "writable" ELSE "install",
             e, LogHead, nodes[w].applied)]
    /\ UNCHANGED <<journal, acknowledged, clock, lease>>

Touch(w) ==
    /\ Scenario # "progress"
    /\ authority.holder = w
    /\ authority.touched < clock
    /\ authority' = [authority EXCEPT !.touched = clock]
    /\ UNCHANGED <<journal, nodes, acknowledged, sealed, clock, lease>>

Custody ==
    /\ Mode = "Multi" /\ Scenario # "progress"
    /\ authority.holder # Nobody /\ ~authority.custody /\ ~authority.ended
    /\ authority.epoch < MaxEpoch /\ clock >= authority.touched + Quiet
    /\ authority' = [authority EXCEPT !.epoch = @ + 1, !.holder = Nobody,
                                   !.custody = TRUE, !.touched = clock]
    /\ UNCHANGED <<journal, nodes, acknowledged, sealed, clock, lease>>

Install(w) ==
    /\ nodes[w].phase = "install" /\ authority.holder = w
    /\ authority.epoch = nodes[w].seen
    /\ nodes' = [nodes EXCEPT ![w].phase = "catchup", ![w].installed = authority.epoch]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

Apply(w) ==
    /\ nodes[w].applied < LogHead
    /\ nodes' = [nodes EXCEPT ![w].applied = @ + 1]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

Serve(w) ==
    /\ authority.holder = w /\ nodes[w].seen = authority.epoch
    /\ nodes[w].phase = "catchup" \/ (Control = "append-before-install" /\ nodes[w].phase = "install")
    /\ nodes[w].cover = nodes[w].applied
    /\ nodes' = [nodes EXCEPT ![w].phase = "writable"]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

AppendBatch(w, observedStamp) ==
    /\ authority.holder = w /\ nodes[w].seen = authority.epoch /\ ~authority.ended
    /\ nodes[w].phase = "writable" /\ nodes[w].pending = 0 /\ LogHead < MaxHead
    /\ nodes[w].applied = LogHead \/ Control = "serve-before-catchup"
    /\ journal' = Append(journal,
          [epoch |-> authority.epoch, owner |-> w, basis |-> nodes[w].applied,
           installed |-> nodes[w].installed,
           stamp |-> IF Control = "stamp-without-carry" THEN observedStamp
                     ELSE Max(observedStamp, LastStamp + 1)])
    /\ nodes' = [nodes EXCEPT ![w].pending = LogHead + 1]
    /\ authority' = [authority EXCEPT !.touched = clock]
    /\ UNCHANGED <<acknowledged, sealed, clock, lease>>

Acknowledge(w) ==
    LET p == nodes[w].pending IN
    /\ p \in RecordPositions /\ p <= LogHead /\ journal[p].owner = w
    /\ journal[p].epoch = nodes[w].seen /\ nodes[w].phase = "writable"
    /\ p <= nodes[w].applied \/ Control = "ack-before-apply"
    /\ acknowledged' = acknowledged \cup {[at |-> p, applied |-> nodes[w].applied]}
    /\ nodes' = [nodes EXCEPT ![w].pending = 0]
    /\ UNCHANGED <<journal, authority, sealed, clock, lease>>

Crash(w) ==
    /\ Scenario # "progress"
    /\ nodes[w].phase # "follower"
    /\ nodes' = [nodes EXCEPT ![w] = Node("follower", 0, 0, 0)]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

Retire(w) ==
    /\ Mode = "Multi" /\ Scenario # "progress"
    /\ authority.holder = w /\ ~authority.ended
    /\ nodes[w].phase = "writable" /\ nodes[w].pending = 0 /\ nodes[w].applied = LogHead
    /\ authority' = [authority EXCEPT !.ended = TRUE]
    /\ nodes' = [nodes EXCEPT ![w].phase = "ended"]
    /\ UNCHANGED <<journal, acknowledged, sealed, clock, lease>>

StartRead(w) ==
    /\ Scenario = "serving"
    /\ ~nodes[w].reading
    /\ nodes' = [nodes EXCEPT ![w].readMin = LogHead, ![w].reading = TRUE]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

ReplyRead(w) ==
    /\ Scenario = "serving" /\ nodes[w].reading
    /\ nodes[w].applied = LogHead \/ Control = "stale-head"
    /\ nodes' = [nodes EXCEPT ![w].readCut = nodes[w].applied,
                             ![w].reading = FALSE]
    /\ UNCHANGED <<journal, authority, acknowledged, sealed, clock, lease>>

BeginLease ==
    /\ ~lease.closed /\ lease.renewal = "idle"
    /\ lease' = [lease EXCEPT !.renewal = "reading", !.request = clock,
                             !.valid = FALSE, !.restarted = FALSE]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

ReadBinding ==
    /\ lease.renewal = "reading"
    /\ lease' = [lease EXCEPT !.renewal = "ready", !.selected = ~lease.closed]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

CompleteLease ==
    /\ lease.renewal = "ready"
    /\ lease' = [lease EXCEPT !.renewal = "idle", !.valid = lease.selected,
          !.request = IF Control = "permit-from-response-time" THEN clock ELSE @]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

CloseBinding ==
    /\ ~lease.closed
    /\ lease' = [lease EXCEPT !.closed = TRUE, !.observed = clock]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

Publish ==
    /\ lease.closed /\ ~lease.published
    /\ clock >= lease.observed + (IF Control = "drain-no-rate-margin" THEN Window ELSE Drain)
    /\ lease' = [lease EXCEPT !.published = TRUE]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

LeaseValid == lease.valid /\ clock < lease.request + Window + 1

LeaseUse ==
    /\ IF Control = "stale-follower-admission" THEN lease.valid ELSE LeaseValid
    /\ ~lease.held
    /\ lease' = [lease EXCEPT !.held = TRUE, !.late = lease.published]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

ReleaseRead ==
    /\ lease.held
    /\ lease' = [lease EXCEPT !.held = FALSE]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

Reclaim ==
    /\ lease.published /\ lease.oldPresent
    /\ ~lease.held \/ Control = "age-only-collection"
    /\ lease' = [lease EXCEPT !.oldPresent = FALSE]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

Restart ==
    /\ lease.renewal # "idle" \/ lease.valid \/ lease.held
    /\ lease' = [lease EXCEPT !.renewal = "idle", !.held = FALSE, !.restarted = TRUE,
                             !.valid = IF Control = "persist-permit" THEN @ ELSE FALSE]
    /\ UNCHANGED <<journal, authority, nodes, acknowledged, sealed, clock>>

Promote == Claim(Preferred) \/ Install(Preferred) \/ Apply(Preferred) \/ Serve(Preferred)

Next == Tick \/
    IF Scenario = "lease" THEN
        BeginLease \/ ReadBinding \/ CompleteLease \/ CloseBinding \/ Publish \/ LeaseUse \/ ReleaseRead \/ Reclaim \/ Restart
    ELSE
        Custody \/ \E w \in Writers:
            Claim(w) \/ Touch(w) \/ Install(w) \/ Apply(w) \/ Serve(w) \/
            (\E stamp \in (IF Scenario = "stamps" THEN 0..MaxTime ELSE {0}): AppendBatch(w, stamp)) \/
            Acknowledge(w) \/ Crash(w) \/ Retire(w) \/ StartRead(w) \/ ReplyRead(w)

Safety == Init /\ [][Next]_vars
Spec == Safety /\ WF_vars(Tick) /\ WF_vars(Promote)

OneEffectiveTenure ==
    \A i, j \in 1..LogHead : i <= j =>
      /\ journal[i].epoch <= journal[j].epoch
      /\ journal[i].epoch = journal[j].epoch => journal[i].owner = journal[j].owner

AcksCovered ==
    \A ack \in acknowledged :
      /\ ack.at <= ack.applied
      /\ \A s \in sealed : journal[ack.at].epoch < s.epoch => ack.at <= s.cover

ResolveBasis == \A i \in 1..LogHead : journal[i].basis = i - 1
StartIndependentOfRecordedStamp == GuardPermits(LastStamp) = GuardPermits(0)
StampsIncreasing == \A i, j \in 1..LogHead : i < j => journal[i].stamp < journal[j].stamp
NoTakeoverAfterUnacknowledgedCommit ==
    ~\E p \in 1..LogHead, s \in sealed :
        /\ journal[p].epoch < s.epoch /\ p <= s.cover
        /\ ~\E ack \in acknowledged : ack.at = p
AppendAfterInstall == \A i \in 1..LogHead : journal[i].installed = journal[i].epoch
ServeAfterCatchUp == \A w \in Writers : nodes[w].phase = "writable" => nodes[w].cover <= nodes[w].applied
GuardedSealWaited == \A s \in sealed : s.quiet
CustodyNoRecords == \A i \in 1..LogHead : journal[i].owner \in Writers
FreshReadCovers == \A w \in Writers : ~nodes[w].reading => nodes[w].readMin <= nodes[w].readCut
LeaseClearedOnRestart == lease.restarted => ~lease.valid
NoLateService == ~lease.late
LiveReaderHasObject == lease.held => lease.oldPresent
EventuallyServing == <>(nodes[Preferred].phase = "writable")
=============================================================================
