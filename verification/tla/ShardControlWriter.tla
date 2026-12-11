---------------------------- MODULE ShardControlWriter ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANT Mutation

Kinds == {"lease", "scope", "segment", "mark"}
Entry(kind, top, ordinal, folded, opened) ==
    [kind |-> kind, top |-> top, ordinal |-> ordinal, folded |-> folded, opened |-> opened]

VARIABLES prepared, granted, homeTip, outstanding, begun, pending, slot,
          control, lease, tenureFrom, physicalEnd, lostEnd, replay, epoch, settleRecords

vars == <<prepared, granted, homeTip, outstanding, begun, pending, slot,
          control, lease, tenureFrom, physicalEnd, lostEnd, replay, epoch, settleRecords>>

Init ==
    /\ prepared = FALSE /\ granted = 0 /\ homeTip = 0 /\ outstanding = {} /\ begun = 0
    /\ pending = {} /\ slot = <<>> /\ control = <<>> /\ lease = 0 /\ tenureFrom = 0
    /\ physicalEnd = 0 /\ lostEnd = 0 /\ replay = "idle" /\ epoch = 1 /\ settleRecords = 0

Prepare ==
    /\ ~prepared /\ prepared' /\ granted' = 1 /\ homeTip' = 1 /\ physicalEnd' = 1
    /\ UNCHANGED <<outstanding, begun, pending, slot, control, lease, tenureFrom, lostEnd, replay, epoch, settleRecords>>

Grant ==
    /\ prepared /\ granted < 5
    /\ granted' = granted + 1 /\ outstanding' = outstanding \cup {granted + 1}
    /\ UNCHANGED <<prepared, homeTip, begun, pending, slot, control, lease, tenureFrom, physicalEnd, lostEnd, replay, epoch, settleRecords>>

BeginPlace ==
    /\ prepared /\ granted < 5 /\ begun = 0
    /\ granted' = granted + 1 /\ begun' = granted + 1 /\ outstanding' = outstanding \cup {granted + 1}
    /\ UNCHANGED <<prepared, homeTip, pending, slot, control, lease, tenureFrom, physicalEnd, lostEnd, replay, epoch, settleRecords>>

AppendHome ==
    /\ replay = "idle" /\ Len(slot) = 0 /\ physicalEnd < 8
    /\ \E v \in outstanding:
          /\ Mutation = "overtake-home" \/ \A earlier \in outstanding: v <= earlier
          /\ homeTip' = v /\ outstanding' = outstanding \ {v}
          /\ begun' = IF begun = v THEN 0 ELSE begun
    /\ physicalEnd' = physicalEnd + 1
    /\ UNCHANGED <<prepared, granted, pending, slot, control, lease, tenureFrom, lostEnd, replay, epoch, settleRecords>>

Ask ==
    /\ \E k \in Kinds \ pending: pending' = pending \cup {k}
    /\ UNCHANGED <<prepared, granted, homeTip, outstanding, begun, slot, control, lease, tenureFrom,
                   physicalEnd, lostEnd, replay, epoch, settleRecords>>

Due == IF begun = 0 \/ Mutation = "mark-past-cr6" THEN pending
       ELSE IF Mutation = "blocked-mark-holds-slot" /\ "mark" \in pending THEN {}
       ELSE pending \ {"mark"}
Order == <<"lease", "scope", "segment", "mark">>
Stamp == IF Len(control) > 0 /\ control[Len(control)].top = granted
         THEN control[Len(control)].ordinal + 1 ELSE 0

Compose ==
    /\ prepared \/ Mutation = "control-before-prepare"
    /\ Len(slot) = 0 /\ replay = "idle" /\ physicalEnd <= 7 /\ Len(control) < 6
    /\ Cardinality(Due) > 0
    /\ LET due == SelectSeq(Order, LAMBDA kind: kind \in Due) IN
       slot' = [i \in 1..Len(due) |->
           Entry(due[i], granted, Stamp + i - 1,
               IF due[i] = "mark" THEN IF Mutation = "restamp-mark" THEN granted + 1 ELSE granted ELSE 0,
               IF tenureFrom = 0 /\ i = 1 /\ due[i] \in {"lease", "mark"} THEN 2 ELSE 0)]
    /\ pending' = pending \ Due
    /\ granted' = IF Mutation = "spend-control-version" THEN granted + 1 ELSE granted
    /\ UNCHANGED <<prepared, homeTip, outstanding, begun, control, lease, tenureFrom, physicalEnd, lostEnd, replay, epoch, settleRecords>>

ApplyGroup ==
    /\ control' = IF Mutation = "reverse-control" /\ Len(slot) > 1
                   THEN control \o [i \in 1..Len(slot) |-> slot[Len(slot) - i + 1]]
                   ELSE control \o slot
    /\ lease' = IF \E i \in 1..Len(slot): slot[i].kind = "lease" THEN 5 ELSE lease
    /\ tenureFrom' = IF slot[1].opened > 0 THEN slot[1].opened ELSE tenureFrom
    /\ homeTip' = IF Mutation = "control-is-home" THEN slot[1].top ELSE homeTip
    /\ slot' = <<>>

Acknowledge ==
    /\ replay = "idle" /\ Len(slot) > 0 /\ physicalEnd + Len(slot) <= 8
    /\ ApplyGroup /\ physicalEnd' = physicalEnd + Len(slot)
    /\ UNCHANGED <<prepared, granted, outstanding, begun, pending, lostEnd, replay, epoch, settleRecords>>

LoseReply ==
    /\ replay = "idle" /\ Len(slot) > 0 /\ physicalEnd + Len(slot) <= 8
    /\ lostEnd' \in {physicalEnd, physicalEnd + Len(slot)} /\ replay' = "unknown"
    /\ UNCHANGED <<prepared, granted, homeTip, outstanding, begun, pending, slot, control, lease, tenureFrom,
                   physicalEnd, epoch, settleRecords>>

Reseal ==
    /\ replay = "unknown" /\ replay' = "resealed"
    /\ epoch' = IF Mutation = "unknown-is-fenced" THEN epoch + 1 ELSE epoch
    /\ settleRecords' = IF Mutation = "send-to-settle" THEN settleRecords + 1 ELSE settleRecords
    /\ UNCHANGED <<prepared, granted, homeTip, outstanding, begun, pending, slot, control, lease, tenureFrom, physicalEnd, lostEnd>>

ReadBack ==
    /\ replay = "resealed" /\ replay' = "idle"
    /\ IF lostEnd >= physicalEnd + Len(slot) /\ Mutation # "duplicate-landed"
       THEN /\ ApplyGroup /\ physicalEnd' = lostEnd /\ UNCHANGED pending
       ELSE /\ pending' = pending \cup {slot[i].kind : i \in 1..Len(slot)}
            /\ slot' = <<>> /\ UNCHANGED <<control, lease, tenureFrom, homeTip>>
            /\ physicalEnd' = IF Mutation = "duplicate-landed" THEN physicalEnd ELSE lostEnd
    /\ UNCHANGED <<prepared, granted, outstanding, begun, lostEnd, epoch, settleRecords>>

Next == Prepare \/ Grant \/ BeginPlace \/ AppendHome \/ Ask \/ Compose \/ Acknowledge \/ LoseReply \/ Reseal \/ ReadBack
Spec == Init /\ [][Next]_vars

HC1 ==
    /\ (~prepared => Len(control) = 0 /\ Len(slot) = 0)
    /\ Cardinality(outstanding) <= granted - homeTip
    /\ \A i \in 1..Len(control): control[i].kind = "mark" => control[i].top = control[i].folded
    /\ \A i \in 1..Len(slot): slot[i].kind = "mark" => slot[i].top = slot[i].folded
HC2 == \A i \in 2..Len(control):
    LET a == control[i - 1] b == control[i] IN a.top < b.top \/ (a.top = b.top /\ a.ordinal < b.ordinal)
V1H == \A v \in outstanding: v > homeTip
CR6 == begun > 0 /\ Len(slot) > 0 => \A i \in 1..Len(slot): slot[i].kind # "mark" \/ slot[i].top < begun
BlockedMarkAllowsLease == prepared /\ begun > 0 /\ Len(slot) = 0 /\ "lease" \in pending => "lease" \in Due
CR4 == tenureFrom \in {0, 2}
V7 == lease = 5 => \E i \in 1..Len(control): control[i].kind = "lease"
SLPrime == epoch = 1 /\ settleRecords = 0 /\ (replay = "idle" => physicalEnd >= lostEnd)

=============================================================================
