--------------------------- MODULE ShardControlReaders ---------------------------
EXTENDS Naturals, Sequences

CONSTANT Mutation

Frame(stream, kind, v, ordinal, lease, tenure) ==
    [stream |-> stream, kind |-> kind, v |-> v, ordinal |-> ordinal,
     lease |-> lease, tenure |-> tenure]

Prepare == Frame("home", "prepare", 2, 0, 0, 0)
Lease == Frame("control", "lease", 8, 0, 12, 9)
Mark == Frame("control", "mark", 8, 1, 0, 0)
Copy == Frame("home", "copy", 4, 0, 0, 0)
Later == Frame("home", "data", 10, 0, 0, 0)
Legacy == Frame("home", "mark", 5, 0, 0, 0)
NewLease == Frame("control", "lease", 13, 0, 20, 14)

Inputs == {
    <<Prepare, Lease, Mark, Copy, Later, NewLease>>,
    <<Lease>>,
    <<Prepare, Lease, Mark, Mark>>,
    <<Prepare, Copy, Legacy>>
}

VARIABLES input, rootPrepared, pos, rejected, prepared, home, control,
          top, lease, tenure, reached, stopped

vars == <<input, rootPrepared, pos, rejected, prepared, home, control,
          top, lease, tenure, reached, stopped>>

Init ==
    /\ \/ /\ input \in Inputs
          /\ rootPrepared = FALSE
       \/ /\ input = <<Lease, Mark, Copy>>
          /\ rootPrepared = TRUE
    /\ pos = 0
    /\ rejected = FALSE
    /\ prepared = (rootPrepared /\ Mutation # "ignore-prepared-root")
    /\ home = <<>>
    /\ control = <<>>
    /\ top = 0
    /\ lease = 0
    /\ tenure = 0
    /\ reached = <<>>
    /\ stopped = FALSE

Above(a, b) == a.v > b.v \/ (a.v = b.v /\ a.ordinal > b.ordinal)
Max(a, b) == IF a > b THEN a ELSE b
Cut == 4

FoldFrame(f) ==
    /\ rejected' = FALSE
    /\ prepared' = prepared \/ f.kind = "prepare"
    /\ home' = IF f.stream = "home" \/ Mutation = "control-is-home"
               THEN Append(home, f) ELSE home
    /\ control' = IF f.stream = "control" THEN Append(control, f) ELSE control
    /\ top' = IF f.stream = "home" \/ Mutation # "home-only-top"
              THEN Max(top, f.v) ELSE top
    /\ lease' = IF f.kind = "lease" THEN f.lease ELSE lease
    /\ tenure' = IF f.tenure > 0
                 THEN IF Mutation = "header-tenure" THEN f.v ELSE f.tenure
                 ELSE tenure
    /\ stopped' = stopped \/ (f.v > Cut /\ (f.stream = "home" \/ Mutation = "stop-at-control"))
    /\ reached' = IF ~stopped /\ f.stream = "home" /\ f.v <= Cut
                  THEN Append(reached, f) ELSE reached

Admitted(f) ==
    IF f.stream = "control"
    THEN (prepared \/ Mutation = "early-control")
         /\ (IF Len(control) = 0 THEN TRUE ELSE Above(f, control[Len(control)]) \/ Mutation = "duplicate-address")
    ELSE IF Len(home) = 0 THEN TRUE ELSE f.v > home[Len(home)].v

ReadNext ==
    /\ ~rejected
    /\ pos < Len(input)
    /\ LET f == input[pos + 1] IN
       IF Admitted(f)
       THEN /\ pos' = pos + 1
            /\ FoldFrame(f)
            /\ UNCHANGED <<input, rootPrepared>>
       ELSE /\ rejected' = TRUE
            /\ UNCHANGED <<input, rootPrepared, pos, prepared, home, control,
                           top, lease, tenure, reached, stopped>>

Spec == Init /\ [][ReadNext]_vars

Prefix == SubSeq(input, 1, pos)
HomeOnly(s) == SelectSeq(s, LAMBDA f: f.stream = "home")
ControlOnly(s) == SelectSeq(s, LAMBDA f: f.stream = "control")
MaxVersion(s) == CHOOSE m \in 0..20:
    (m = 0 \/ \E i \in 1..Len(s): s[i].v = m) /\ \A i \in 1..Len(s): s[i].v <= m

PreparedControl == \A i \in 1..pos: input[i].stream = "control" =>
    rootPrepared \/ (\E j \in 1..(i - 1): input[j].kind = "prepare")
PreparedRootAccepts == rootPrepared => ~rejected
SeparatedStreams == home = HomeOnly(Prefix) /\ control = ControlOnly(Prefix)
ControlAddressOrder == \A i \in 2..Len(control): Above(control[i], control[i - 1])
LogTop == top = MaxVersion(Prefix)
BoundedHomeRead == reached = SelectSeq(HomeOnly(Prefix), LAMBDA f: f.v <= Cut)
DurableLeaseAndTenure ==
    LET leases == SelectSeq(Prefix, LAMBDA f: f.kind = "lease") IN
    IF Len(leases) = 0 THEN lease = 0 /\ tenure = 0
    ELSE /\ lease = leases[Len(leases)].lease
         /\ tenure = leases[Len(leases)].tenure

Judge(f, w) == f.v = w /\ (f.kind = "mark" \/ Mutation = "any-judge")
    /\ (f.stream = "home" \/ (f.stream = "control" /\ Mutation # "legacy-judge-only"))

AuthenticJudge ==
    \A i \in 1..pos:
        LET f == input[i] IN Judge(f, f.v) = (f.kind = "mark") /\ ~Judge(f, f.v + 1)

=============================================================================
