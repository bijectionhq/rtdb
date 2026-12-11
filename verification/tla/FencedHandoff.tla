------------------------------ MODULE FencedHandoff ------------------------------
EXTENDS Integers, FiniteSets

CONSTANTS K, SlotCount, ShardCount, TopologyOpenMax, Profile, Mutation
ASSUME K >= 2 /\ SlotCount >= 2 /\ ShardCount >= 1 /\ TopologyOpenMax > 0

Dbs == 1..K
Slots == 1..SlotCount
Root == <<1, 0, 0>>
Epoch == <<1, 0, 1>>
Restore == <<1, 1, 0>>
RestoreAgain == <<1, 2, 0>>
Fork == <<2, 0, 0>>
Sibling == <<3, 0, 0>>
Loss == <<4, 0, 0>>
LossAgain == <<5, 0, 0>>
Lineages == {Root, Epoch, Restore, RestoreAgain, Fork, Sibling, Loss, LossAgain}
NoOrder == <<Root, 0>>
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b) == IF a < b THEN a ELSE b
MaxOf(ns) == CHOOSE n \in ns : \A m \in ns : m <= n
Authority(generation, line) == <<generation, line>>
Genesis == Authority(0, Root)
Cell(issuer, retired) == [generation |-> issuer[1], line |-> issuer[2], retired |-> retired]
Issuer(cell) == Authority(cell.generation, cell.line)
NoStamp == Cell(Authority(-1, Root), {})
NoDecision == [stamp |-> NoStamp, range |-> {}, retired |-> {}]
LedgerDb(line) == IF line[1] = Root[1] THEN 1 ELSE K
Bug(name) == Mutation = name

Below(a, b) ==
    /\ a[1] = b[1]
    /\ (a[2] < b[2] \/ (a[2] = b[2] /\ a[3] < b[3]))

Predecessors(l) ==
    CASE l \in {Fork, Sibling, Loss} -> {1}
      [] l = LossAgain -> {1, 4}
      [] OTHER -> {}

Dominates(a, b) == a = b \/ Below(b, a) \/ b[1] \in Predecessors(a)

\* A range is represented by its members in the bounded lineage universe.
\* A whole-id seal uses id_end, including markers and epochs absent at sealing.
IdRange(id) == {l \in Lineages : l[1] = id}
OlderRange(l) == {old \in Lineages :
    /\ Below(old, l)
    /\ (l[3] = 0 \/ old[2] = l[2])}

NormalProfiles ==
    {"seat", "split", "merge", "split-join", "data", "enroll", "open", "admission",
     "rewind", "sweep", "fork", "loss", "cold", "wire", "stale-seal", "rebuild"}
Profiles ==
    CASE Profile = "all" -> NormalProfiles \cup {"stamp-race"}
      [] Profile = "protocol" -> NormalProfiles
      [] OTHER -> {Profile}

VARIABLE f

Entry(value, at) == [value |-> value, at |-> at]
Record(l, i, v, at) == [line |-> l, inc |-> i, value |-> v, at |-> at]
NoRecord == Record(Root, 0, 0, 0)
SlotsAt(v) == [s \in Slots |-> v]
SeedEntries == [l \in Lineages |-> [s \in Slots |->
    IF l = Root THEN Entry(1, 1) ELSE Entry(0, 0)]]
EmptyEntries == [l \in Lineages |-> [s \in Slots |-> Entry(0, 0)]]

Order(kind, key, stage) == [kind |-> kind, key |-> key, stage |-> stage,
                            age |-> 0, elapsed |-> 0, done |-> {}]
IdleOrder == Order("none", NoOrder, "idle")
Sources(kind) == IF kind = "merge" THEN {1, 2} ELSE {1}
Children(kind) == IF kind = "merge" THEN {1} ELSE {1, 2}

SeedDb(live, parked, cell) ==
    [stamp |-> IF live THEN cell ELSE NoStamp,
     stampFloor |-> IF live THEN cell.generation ELSE -1,
     issued |-> IF live THEN {Issuer(cell)} ELSE {},
     confirmIssuers |-> IF live THEN {Issuer(cell)} ELSE {},
     life |-> IF live THEN "admitted" ELSE "outside",
     inc |-> 1, pos |-> IF live THEN 1 ELSE 0, open |-> 1, ownerOpen |-> 1,
     bits |-> IF live THEN {1} ELSE {},
     entries |-> IF live THEN SeedEntries ELSE EmptyEntries,
     seals |-> {}, confirms |-> IF live THEN {Root} ELSE {},
     readBack |-> TRUE, enrolled |-> live, parked |-> parked,
     records |-> [s \in Slots |-> IF live THEN Record(Root, 1, 1, 1) ELSE NoRecord],
     admittedAt |-> IF live THEN 1 ELSE 0,
     page |-> [line |-> Root, inc |-> 0, pos |-> 0,
               values |-> SlotsAt(0), slots |-> {}, confirmed |-> FALSE,
               witnesses |-> [s \in Slots |-> NoRecord]],
     handoffs |-> {}, receiptInc |-> 0, writes |-> {}, collected |-> {}]

StartDb(p, d, cell) == SeedDb(
    ~(p \in {"admission", "enroll", "sweep", "fork", "loss", "split-join"} /\ d = K),
    p = "cold", cell)

Init ==
    \E p \in Profiles :
      LET initial == IF p = "cold" THEN Restore ELSE Root
          cell == IF p = "cold" THEN Cell(Authority(1, initial), OlderRange(initial))
                                ELSE Cell(Genesis, {})
          held == IF p = "merge" THEN {1, 2} ELSE {1}
      IN f =
        [profile |-> p,
         ledger |-> [line |-> initial, remembered |-> initial, pos |-> 1,
                     values |-> SlotsAt(1), held |-> held, order |-> IdleOrder,
                     phase |-> "work", targets |-> {}, done |-> {},
                     replayOrder |-> "none", oldWinner |-> NoStamp, issued |-> Issuer(cell)],
         cell |-> cell, stamped |-> {cell}, acted |-> {},
         stampDecision |-> NoStamp, sealDecision |-> NoDecision,
         directory |-> [d \in Dbs |-> StartDb(p, d, cell).bits],
         data |-> [d \in Dbs |->
             IF p = "cold"
             THEN [StartDb(p, d, cell) EXCEPT !.confirms = {Restore}, !.seals = OlderRange(Restore),
                       !.entries[Restore] = [s \in Slots |-> Entry(1, 1)],
                       !.records = [s \in Slots |-> Record(Restore, 1, 1, 1)]]
             ELSE StartDb(p, d, cell)],
         tenures |-> {<<initial, s, 1>> : s \in held},
         voids |-> {}, pending |-> 0, down |-> {}, ledgerUp |-> TRUE,
         storeUp |-> TRUE, faults |-> {}, violations |-> {}, probe |-> <<"none", "none">>]

L == f.ledger
Db(d) == f.data[d]
A == {d \in Dbs : Db(d).life \in {"admitted", "admitting"}}
Up(d) == d \notin f.down /\ Db(d).life # "disposed"
Active == L.phase = "work"
Sealed(d, l) == l \in Db(d).seals
CurrentRecord(d, s) ==
    LET r == Db(d).records[s]
    IN /\ r.line = L.line /\ r.inc = Db(d).inc /\ r.value >= L.values[s]
       /\ r.at > 0 /\ r.at <= Db(d).pos
Settled(s) == \A d \in A : CurrentRecord(d, s)

\* Oracle for a fresh claim, independent of the implemented admission checks.
ClaimLaw(d, l, s, v) ==
    /\ Db(d).life # "disposed"
    /\ l[1] \in (f.directory[d] \cap Db(d).bits)
    /\ Db(d).enrolled /\ Db(d).ownerOpen = Db(d).open
    /\ l \in Db(d).confirms /\ ~Sealed(d, l)
    /\ v > 0 /\ Db(d).entries[l][s].value = v

Admits(d, l, s, v) ==
    /\ Db(d).life # "disposed"
    /\ ((Db(d).enrolled /\ Db(d).ownerOpen = Db(d).open) \/ Bug("unfolded_owner"))
    /\ (f.storeUp \/ ~Bug("store_blocks_claims"))
    /\ l \in Db(d).confirms
    /\ ~Sealed(d, l)
    /\ v > 0
    /\ IF Bug("non_equal_claim") THEN v <= Db(d).entries[l][s].value
                                ELSE v = Db(d).entries[l][s].value

Audit(st, label, ok) ==
    IF ok THEN st ELSE [st EXCEPT !.violations = @ \cup {label}]

WithIssuer(db, issuer) ==
    [db EXCEPT !.issued = @ \cup {issuer}, !.stampFloor = Max(@, issuer[1])]
WithConfirm(db, issuer) ==
    [WithIssuer(db, issuer) EXCEPT !.confirmIssuers = @ \cup {issuer}]
HigherStamp(a, b) == IF a.generation >= b.generation THEN a ELSE b
WithStamp(db, stamp) ==
    [WithIssuer(db, Issuer(stamp)) EXCEPT !.stamp = HigherStamp(@, stamp),
        !.bits = @ \cup {stamp.line[1]}, !.pos = @ + 1]

FloorAllows(d, issuer) == issuer[1] >= Db(d).stampFloor \/ Bug("no_stamp_floor")

Raised(d, l, slots, values) ==
    LET moved == {s \in slots : values[s] > Db(d).entries[l][s].value}
    IN IF Sealed(d, l) \/ moved = {} THEN Db(d)
       ELSE [Db(d) EXCEPT !.entries[l] =
                 [s \in Slots |-> IF s \in moved THEN Entry(values[s], Db(d).pos + 1)
                                                  ELSE Db(d).entries[l][s]],
                          !.pos = @ + 1]

NewTenures(l, slots, v) == {<<l, s, v>> : s \in slots}

\* H1 permits a successor to supersede Fencing. Two H1s suffice to test that
\* an H3 from the first discharges only waiters at or below its value.
Transfer(s) ==
    /\ f.profile \in {"seat", "data", "admission", "rewind", "split", "merge", "split-join"}
    /\ Active /\ f.ledgerUp /\ s \in L.held /\ L.pos < 3
    /\ LET assigned == L.order.stage = "assigned" /\ s \in Sources(L.order.kind)
       IN /\ (~assigned \/ Bug("transfer_assigned"))
          /\ f' = Audit([f EXCEPT !.ledger.pos = @ + 1,
                           !.ledger.values[s] = L.pos + 1,
                           !.tenures = @ \cup NewTenures(L.line, {s}, L.pos + 1)],
                        "assigned-transfer", ~assigned)

\* H2 and S2 are write-free. Home reads back before returning an uncertain
\* global. Recovery, duplicate H2 and ReadFences observe the same boundary.
RaiseSeat(d, s) ==
    /\ f.profile \in {"seat", "data", "admission", "rewind", "split", "merge", "split-join"}
    /\ Active /\ Up(d) /\ d \in A /\ L.line[1] \in f.directory[d]
    /\ ~(L.order.stage = "assigned" /\ s \in Sources(L.order.kind))
    /\ Raised(d, L.line, {s}, L.values) # Db(d)
    /\ f' = [f EXCEPT !.data[d] = Raised(d, L.line, {s}, L.values)]

ReadBack(d) ==
    /\ Up(d) /\ ~Db(d).readBack
    /\ f' = [f EXCEPT !.data[d].readBack = TRUE]

H3(d, s) ==
    /\ Active /\ f.ledgerUp /\ Up(d) /\ d \in A
    /\ (L.order.stage # "assigned" \/ s \notin Sources(L.order.kind))
    /\ (Db(d).readBack \/ Bug("speculative_reply"))
    /\ LET e == Db(d).entries[L.line][s]
           at == IF Db(d).readBack THEN e.at ELSE Db(d).pos + 1
           r == Record(L.line, Db(d).inc, e.value, at)
       IN /\ e.value >= L.values[s] /\ Db(d).records[s] # r
          /\ f' = Audit([f EXCEPT !.data[d].records[s] = r],
                        "uncommitted-boundary", at = e.at)

\* H4 starts from one head read. Actors retain old claims across H1, restores,
\* loss and switches. A refusal is a stuttering decision in the bounded model.
StartCollector(d, t) ==
    /\ f.profile \in {"seat", "split", "merge", "split-join", "data", "open", "rewind", "sweep", "fork", "loss"}
    /\ Active /\ Up(d) /\ t \in f.tenures /\ Db(d).collected = {}
    /\ LET valid == ClaimLaw(d, t[1], t[2], t[3])
       IN /\ (valid \/ Bug("skip_start_read"))
          /\ f' = Audit([f EXCEPT !.data[d].collected = @ \cup {t}],
                        "collector-start", valid)

VoidsIn(d) == Db(d).handoffs \cap f.voids

TenureWrite(d, t) ==
    /\ Up(d) /\ t \in f.tenures /\ t \notin Db(d).writes
    /\ Admits(d, t[1], t[2], t[3])
    /\ (VoidsIn(d) = {} \/ Bug("cleanup_after_write")
       \/ ~(t[1] = L.line /\ t[3] = L.values[t[2]]))
    /\ LET oldSource == \E order \in Db(d).handoffs \ f.voids :
                 /\ order[1] = t[1] /\ t[3] < order[2]
                 /\ t[2] \in Sources(L.order.kind)
           firstAct == VoidsIn(d) = {} \/ t[1] # L.line \/ t[3] # L.values[t[2]]
           updated == [f EXCEPT !.data[d].writes = @ \cup {t},
                                 !.data[d].receiptInc = Db(d).inc,
                                 !.data[d].pos = @ + 1]
       IN f' = Audit(Audit(Audit(updated, "claim", ClaimLaw(d, t[1], t[2], t[3])),
                            "write-after-s1", ~oldSource), "cleanup-first", firstAct)

Zombie(d, t) == (t[1] = L.line /\ t[3] < L.values[t[2]]) /\ TenureWrite(d, t)
UndoneTenure(d, t) == t[1] # L.line /\ TenureWrite(d, t)
LiveTenure(d, t) ==
    /\ Active /\ t[1] = L.line /\ t[3] = L.values[t[2]]
    /\ (t[3] = 1 \/ t \in Db(d).collected)
    /\ TenureWrite(d, t)

Consumer(d, s) ==
    /\ f.profile \in {"seat", "data", "admission"}
    /\ Up(d) /\ d \in A /\ L.values[s] > 1
    /\ LET r == Db(d).records[s]
       IN \E cut \in 0..Db(d).pos, complete \in BOOLEAN :
          LET safe == /\ complete /\ Db(d).life = "admitted" /\ Db(d).admittedAt > 0
                      /\ CurrentRecord(d, s)
                      /\ cut >= Max(r.at, Db(d).admittedAt)
          IN /\ (safe \/ Bug("route_tenure_consumer")
                         \/ (Bug("incomplete_cut") /\ CurrentRecord(d, s)
                             /\ cut >= Max(r.at, Db(d).admittedAt)))
             /\ f' = Audit(f, "consumer-cut", safe)

\* The topology clock counts elapsed ticks since the last durable S0, S1 or
\* order record. Expiry makes Unassign eligible for one ledger commit.
\* TLA stuttering does not advance this clock or represent a commit.
Assign ==
    /\ f.profile \in {"split", "merge", "rewind", "split-join"}
    /\ Active /\ f.ledgerUp /\ L.order = IdleOrder /\ L.pos = 1
    /\ LET kind == IF f.profile = "merge" THEN "merge" ELSE "split"
           q == L.pos + 1
       IN f' = [f EXCEPT !.ledger.pos = q,
                         !.ledger.order = Order(kind, <<L.line, q>>, "assigned"),
                         !.ledger.values = [s \in Slots |->
                             IF s \in Sources(kind) THEN q ELSE L.values[s]]]

Progress(order) ==
    [order EXCEPT !.age = 0, !.elapsed = IF Bug("assign_based_timer") THEN @ ELSE 0]

S0(d) ==
    /\ Active /\ Up(d) /\ d \in A /\ L.order.stage = "assigned"
    /\ ~Bug("no_s0")
    /\ LET raised == Raised(d, L.line, Sources(L.order.kind), L.values)
       IN /\ raised # Db(d)
          /\ f' = [f EXCEPT !.data[d] = raised, !.ledger.order = Progress(@)]

S1(d, key, kind) ==
    /\ Active /\ Up(d) /\ d \in A /\ key \notin Db(d).handoffs
    /\ ((key = L.order.key /\ L.order.stage = "assigned") \/ key \in f.voids)
    /\ key[1] = L.line
    /\ LET fenced == \A s \in Sources(kind) : Admits(d, key[1], s, key[2])
           accepted == ~Bug("global_mixed_s1")
       IN /\ (fenced \/ Bug("no_s0"))
          /\ f' = Audit(
                 IF ~accepted THEN f
                 ELSE [f EXCEPT !.data[d].pos = @ + 1,
                                !.data[d].handoffs = @ \cup {key},
                                !.ledger.order =
                                    IF key = L.order.key /\ L.order.stage = "assigned"
                                    THEN Progress(@) ELSE @],
                 "global-mixed", accepted)

RecordS1(d) ==
    /\ Active /\ f.ledgerUp /\ L.order.stage = "assigned"
    /\ d \in A \ L.order.done /\ L.order.key \in Db(d).handoffs
    /\ f' = [f EXCEPT !.ledger.order = [Progress(@) EXCEPT !.done = @ \cup {d}]]

SeatChildren ==
    /\ Active /\ f.ledgerUp /\ L.order.stage = "assigned" /\ A \subseteq L.order.done
    /\ LET q == L.pos + 1
           children == Children(L.order.kind)
       IN f' = [f EXCEPT !.ledger.pos = q, !.ledger.order.stage = "children",
                         !.ledger.held = (L.held \ Sources(L.order.kind)) \cup children,
                         !.ledger.values = [s \in Slots |->
                             IF s \in Sources(L.order.kind) \cup children THEN q ELSE L.values[s]],
                         !.tenures = @ \cup NewTenures(L.line, children, q)]

Activate ==
    /\ Active /\ f.ledgerUp /\ L.order.stage = "children"
    /\ \A s \in Sources(L.order.kind) \cup Children(L.order.kind) : Settled(s)
    /\ f' = [f EXCEPT !.ledger.order.stage = "done"]

Tick ==
    /\ Active /\ L.order.stage = "assigned" /\ L.order.age < TopologyOpenMax
    /\ f' = [f EXCEPT !.ledger.order.age = @ + 1,
                      !.ledger.order.elapsed = Min(@ + 1, TopologyOpenMax)]

AbortDue == L.order.age >= TopologyOpenMax
CanAbort ==
    IF Bug("no_unassign") THEN FALSE
    ELSE IF Bug("assign_based_timer") THEN L.order.elapsed >= TopologyOpenMax
                                     ELSE AbortDue

Unassign ==
    /\ Active /\ f.ledgerUp /\ L.order.stage = "assigned" /\ CanAbort
    /\ LET u == L.pos + 1
           sources == Sources(L.order.kind)
           slots == IF L.order.kind = "split" THEN sources \cup {2} ELSE sources
       IN f' = Audit([f EXCEPT !.ledger.pos = u, !.ledger.order.stage = "aborted",
                       !.ledger.values = [s \in Slots |-> IF s \in slots THEN u ELSE L.values[s]],
                       !.voids = @ \cup {L.order.key},
                       !.tenures = @ \cup NewTenures(L.line, sources, u)],
                     "early-abort", AbortDue)

AbortCleanup(d) ==
    /\ Up(d) /\ VoidsIn(d) # {} /\ L.order.stage = "aborted"
    /\ \A s \in Sources(L.order.kind) : Db(d).entries[L.line][s].value >= L.values[s]
    /\ f' = [f EXCEPT !.data[d].handoffs = @ \ f.voids, !.data[d].pos = @ + 1]

\* Faults are one-shot so finite runs can include eventual availability.
DriverOrLedgerFailover ==
    /\ f.profile \in {"seat", "rewind", "sweep"} /\ "ledger" \notin f.faults
    /\ f' = [f EXCEPT !.ledgerUp = FALSE, !.faults = @ \cup {"ledger"}]

ResumeLedger ==
    /\ ~f.ledgerUp
    /\ f' = [f EXCEPT !.ledgerUp = TRUE]

DataHomeFailover(d) ==
    /\ f.profile = "seat" /\ "home" \notin f.faults
    /\ \E s \in Slots : Db(d).entries[L.line][s].value > Db(d).records[s].value
    /\ f' = [f EXCEPT !.data[d].readBack = FALSE, !.faults = @ \cup {"home"}]

DataUnavailable ==
    /\ f.profile \in {"split", "merge", "split-join"} /\ L.order.stage = "assigned"
    /\ "data" \notin f.faults
    /\ f' = [f EXCEPT !.down = {K}, !.faults = @ \cup {"data"}]

ReturnData ==
    /\ f.down # {}
    /\ f' = [f EXCEPT !.down = {}]

StoreUnavailable ==
    /\ f.profile \in {"open", "admission", "sweep"} /\ "store" \notin f.faults
    /\ f' = [f EXCEPT !.storeUp = FALSE, !.faults = @ \cup {"store"}]

ReturnStore ==
    /\ ~f.storeUp
    /\ f' = [f EXCEPT !.storeUp = TRUE]

\* A new incarnated root is taken from the head, or joined with the head of
\* its donor for a populated birth. A loss with no surviving root is empty.
\* A plain wake neither rewinds receipts nor changes the incarnation.
LifecycleKinds == {"hot", "cold", "promotion", "fork", "loss", "empty-loss"}
Inherited(kind) == kind \in {"cold", "promotion", "fork", "loss", "empty-loss"}
JoinHeads(d, donor) ==
    [l \in Lineages |-> [s \in Slots |->
        LET a == Db(d).entries[l][s]
            b == Db(donor).entries[l][s]
        IN IF a.value > b.value \/ (a.value = b.value /\ a.at >= b.at) THEN a ELSE b]]

DataIncarnation(d, kind) ==
    /\ f.profile \in {"data", "sweep", "fork", "loss", "admission"}
    /\ Up(d) /\ d \in A /\ Db(d).inc = 1
    /\ LET donor == IF d = K THEN 1 ELSE K
           joins == IF kind = "empty-loss" THEN EmptyEntries
                    ELSE IF Inherited(kind) THEN JoinHeads(d, donor) ELSE Db(d).entries
           entries == IF Bug("rewind_register") /\ kind = "hot" THEN SeedEntries
                      ELSE IF Bug("drop_donor_head") /\ kind = "promotion" THEN Db(d).entries
                      ELSE joins
           seals == IF kind = "empty-loss" THEN {}
                    ELSE IF Inherited(kind) THEN Db(d).seals \cup Db(donor).seals ELSE Db(d).seals
           confirms == IF Bug("retain_confirmation") /\ kind = "fork" THEN Db(d).confirms
                       ELSE IF Bug("n1_checkpoint_gate") /\ ShardCount = 1 /\ kind = "cold" THEN Db(d).confirms
                       ELSE IF Bug("empty_loss_gate") /\ kind = "empty-loss" THEN Db(d).confirms
                       ELSE {}
           receipt == IF Bug("retain_receipt") THEN Db(d).receiptInc ELSE 0
           bits == IF Inherited(kind) THEN {} ELSE Db(d).bits
           joinAuthority == Inherited(kind) /\ kind # "empty-loss"
           updated == [f EXCEPT !.ledger.done = IF L.phase = "seal" THEN @ \ {d} ELSE @,
                           !.data[d] = [@ EXCEPT !.inc = 2,
                           !.stamp = IF joinAuthority THEN HigherStamp(@, Db(donor).stamp) ELSE @,
                           !.stampFloor = IF joinAuthority THEN Max(@, Db(donor).stampFloor) ELSE @,
                           !.issued = IF joinAuthority THEN @ \cup Db(donor).issued ELSE @,
                           !.confirmIssuers = IF confirms = {} THEN {} ELSE @,
                           !.open = 2, !.entries = entries, !.seals = seals,
                           !.pos = IF Inherited(kind) THEN Max(Db(d).pos, Db(donor).pos) ELSE @,
                           !.confirms = confirms, !.receiptInc = receipt, !.bits = bits,
                           !.enrolled = ~Inherited(kind), !.ownerOpen = 1,
                           !.admittedAt = 0, !.writes = {}]]
       IN f' = Audit(Audit(updated, "head-join", entries = joins),
                    "incarnation-gate", confirms = {})

\* A surviving receipt may answer an identical retry in the same incarnation.
\* With a rewound receipt the attempted retry instead uses the claim path.
RetrySameKey(d) ==
    /\ f.profile = "data" /\ Up(d) /\ Db(d).receiptInc # 0
    /\ f' = Audit(f, "receipt-incarnation", Db(d).receiptInc = Db(d).inc)

LocalIds(d) ==
    {l[1] : l \in {line \in Lineages :
        \/ line \in Db(d).seals \cup Db(d).confirms
        \/ \E s \in Slots : Db(d).entries[line][s].value > 0}}

PlainWake(d) ==
    /\ f.profile = "open" /\ Up(d) /\ Db(d).open = 1
    /\ f' = [f EXCEPT !.data[d].open = 2, !.data[d].enrolled = ShardCount = 1,
                      !.data[d].ownerOpen = IF ShardCount = 1 THEN 2 ELSE @]

OpenEnrollReady(d) ==
    LET need == LocalIds(d) \ Db(d).bits
    IN f.storeUp \/ (need = {} /\ ~Bug("reenroll_plain_wake"))

OpenEnroll(d) ==
    /\ Up(d) /\ ~Db(d).enrolled /\ OpenEnrollReady(d)
    /\ LET ids == IF Bug("skip_inherited_open") THEN {} ELSE LocalIds(d)
           enrolled == Db(d).bits \cup ids
       IN f' = Audit([f EXCEPT !.directory[d] = @ \cup ids,
                        !.data[d].bits = enrolled, !.data[d].enrolled = TRUE,
                        !.data[d].ownerOpen = IF ShardCount = 1 THEN Db(d).open ELSE @],
                     "inherited-open", LocalIds(d) \subseteq enrolled)

FoldFencesEnrolled(d) ==
    /\ Up(d) /\ Db(d).enrolled /\ Db(d).ownerOpen # Db(d).open
    /\ f' = [f EXCEPT !.data[d].ownerOpen = Db(d).open]

GrantReady(d) == Up(d) /\ (~Bug("hold_grants") \/ Db(d).ownerOpen = Db(d).open)
Grant(d) ==
    /\ f.profile = "open" /\ GrantReady(d)
    /\ UNCHANGED f

RegisterRefusal(issuedUnder) ==
    CASE ~f.storeUp -> IF Bug("outage_superseded") THEN "superseded" ELSE "busy"
      [] issuedUnder[1] > f.cell.generation -> "register-behind"
      [] issuedUnder # Issuer(f.cell) -> "superseded"
      [] OTHER -> "applied"

RefuseDuringOutage ==
    /\ ~f.storeUp
    /\ f' = Audit(f, "retryable-outage", RegisterRefusal(L.issued) = "busy")

CrossCellMove(d) ==
    /\ f.profile = "cold" /\ LocalIds(d) # {}
    /\ LET accepted == Bug("cross_cell")
       IN f' = Audit(f, "cell-scope", ~accepted)

\* Admitting is added to A before the first page. The allocator snapshot and
\* expected incarnation travel with each page. Pages for a different incarnation
\* cannot create a record there. Admitted records the page's actual witnesses.
BeginAdmission(d) ==
    /\ f.profile \in {"data", "admission", "sweep", "fork", "loss", "rewind",
                        "stale-seal", "rebuild", "stamp-race", "split-join"}
    /\ (Active \/ L.phase = "admit") /\ f.ledgerUp /\ Up(d)
    /\ ((Db(d).life = "outside" /\ f.profile \in {"admission", "data", "split-join"})
       \/ (d \in A /\ (Db(d).page.inc # Db(d).inc \/ Db(d).page.line # L.line)
                    /\ L.line \notin Db(d).confirms))
    /\ f' = [f EXCEPT !.data[d].life = "admitting",
                      !.data[d].page = [line |-> L.line, inc |-> Db(d).inc, pos |-> L.pos,
                               values |-> L.values, slots |-> {}, confirmed |-> FALSE,
                               witnesses |-> [s \in Slots |-> NoRecord]]]

EnrollFirst(d, l) ==
    /\ Up(d) /\ l[1] \notin f.directory[d]
    /\ (Db(d).life = "admitting" \/ (f.profile = "enroll" /\ d = K))
    /\ f.storeUp
    /\ f' = [f EXCEPT !.directory[d] = @ \cup {l[1]}]

FirstFenceCrash(d) ==
    /\ f.profile = "enroll" /\ Db(d).life = "outside" /\ "first" \notin f.faults
    /\ LET enrolled == L.line[1] \in f.directory[d]
       IN /\ RegisterRefusal(L.issued) = "applied" /\ FloorAllows(d, L.issued)
          /\ (enrolled \/ Bug("append_before_enroll"))
          /\ f' = Audit([f EXCEPT !.data[d] =
                                [WithIssuer(Raised(d, L.line, {1}, L.values), L.issued) EXCEPT
                                         !.bits = IF enrolled THEN {L.line[1]} ELSE {},
                                         !.open = 2, !.enrolled = FALSE],
                                  !.faults = @ \cup {"first"}],
                         "append-enrollment", enrolled)

AdmissionPage(d, s) ==
    /\ Up(d) /\ Db(d).life = "admitting" /\ s \notin Db(d).page.slots
    /\ LET p == Db(d).page
           enrolling == p.line[1] \notin Db(d).bits
           raised == Raised(d, p.line, {s}, p.values)
           db == IF enrolling THEN WithIssuer(raised, L.issued) ELSE raised
       IN /\ p.line = L.line /\ p.line[1] \in f.directory[d] /\ ~p.confirmed
          /\ (enrolling => RegisterRefusal(L.issued) = "applied" /\ FloorAllows(d, L.issued))
          /\ (p.inc = Db(d).inc \/ Bug("skip_expected_incarnation"))
          /\ (s \in L.held \/ ~Bug("skip_free_slots"))
          /\ f' = Audit([f EXCEPT !.data[d] = [db EXCEPT !.page.slots = @ \cup {s},
                                                         !.bits = @ \cup {p.line[1]}]],
                        "page-incarnation", p.inc = Db(d).inc)

ConfirmAdmission(d) ==
    /\ Up(d) /\ Db(d).life = "admitting"
    /\ LET p == Db(d).page
           allSlots == p.slots = Slots
           range == IF Bug("broad_confirm") THEN IdRange(p.line[1]) ELSE {p.line}
           obsolete == LocalIds(d) \ {p.line[1]}
       IN /\ ~p.confirmed /\ p.line = L.line /\ p.inc = Db(d).inc
          /\ RegisterRefusal(L.issued) = "applied" /\ FloorAllows(d, L.issued)
          /\ p.line[1] \in f.directory[d]
          /\ \A id \in obsolete : IdRange(id) \subseteq Db(d).seals
          /\ OlderRange(p.line) \subseteq Db(d).seals
          /\ (allSlots \/ (Bug("skip_free_slots") /\ L.held \subseteq p.slots)
                       \/ (Bug("truncate_pages") /\ p.slots # {}))
          /\ f' = Audit(Audit([f EXCEPT !.data[d] = [WithConfirm(@, L.issued) EXCEPT
                                      !.confirms = @ \cup range, !.page.confirmed = TRUE,
                                      !.page.witnesses = [s \in Slots |->
                                          LET e == Db(d).entries[p.line][s]
                                          IN Record(p.line, p.inc, e.value, e.at)],
                                      !.admittedAt = Db(d).pos + 1, !.pos = @ + 1]],
                              "all-slots", allSlots), "confirm-range", range = {p.line})

AdmissionCommitReady(d) ==
    /\ f.ledgerUp /\ Up(d) /\ Db(d).life = "admitting"
    /\ Db(d).page.confirmed /\ Db(d).page.inc = Db(d).inc /\ Db(d).page.line = L.line
    /\ d \in A
    /\ (~Bug("roster_guard") \/ Db(d).page.pos = L.pos)

RecordAdmission(d) ==
    /\ AdmissionCommitReady(d)
    /\ f' = [f EXCEPT !.data[d].life = "admitted",
                      !.data[d].records = [s \in Slots |->
                          LET page == Db(d).page.witnesses[s]
                              later == Db(d).records[s]
                          IN IF later.line = page.line /\ later.inc = page.inc
                                /\ later.value > page.value THEN later ELSE page]]

\* An old confirm can be judged before the swap and append afterwards.
\* Enrollment precedes the judgement, and its target is outside A.
PrepareOldConfirm ==
    /\ f.profile \in {"sweep", "fork", "loss"} /\ f.pending = 0
    /\ Db(K).confirms = {} /\ Db(K).life = "outside"
    /\ RegisterRefusal(Genesis) = "applied"
    /\ f' = [f EXCEPT !.directory[K] = IF Bug("check_before_enroll") THEN @ ELSE @ \cup {1},
                       !.pending = K]

AppendOldConfirm ==
    /\ f.pending = K /\ Up(K) /\ FloorAllows(K, Genesis)
    /\ LET enrolled == 1 \in f.directory[K]
       IN f' = Audit([f EXCEPT !.directory[K] = @ \cup {1}, !.pending = 0,
                        !.data[K] = [WithConfirm(Raised(K, Root, Slots, SlotsAt(1)), Genesis) EXCEPT
                                      !.confirms = @ \cup {Root}, !.bits = @ \cup {1},
                                      !.enrolled = TRUE]],
                     "enroll-before-check", enrolled)

StaleDriverConfirm ==
    /\ f.profile \in {"sweep", "fork"} /\ f.cell.line # Root
    /\ Db(K).confirms = {} /\ f.storeUp /\ L.phase \in {"seal", "admit", "work"}
    /\ FloorAllows(K, Genesis)
    /\ LET allowed == RegisterRefusal(Genesis) = "applied" \/ Bug("post_listing_confirm")
           enrolled == 1 \in f.directory[K]
       IN /\ allowed
          /\ f' = Audit([f EXCEPT !.data[K] = [WithConfirm(Raised(K, Root, Slots, SlotsAt(1)), Genesis)
                                EXCEPT !.confirms = {Root}, !.bits = {1}, !.enrolled = TRUE],
                            !.directory[K] = @ \cup {1}],
                       "superseded-mutation", Root = f.cell.line /\ enrolled)

UnauthorizedConfirm ==
    /\ f.profile = "enroll" /\ f.storeUp
    /\ LET allowed == Bug("wrong_principal")
       IN f' = Audit(f, "authorization", ~allowed)

\* L-side changes rewind rows, but remember neither an old register revision
\* nor an old roster as the precondition of the next successful CAS.
ChangeLedger(next, undo) ==
    /\ f.ledgerUp /\ next # L.line
    /\ CASE f.profile = "rewind" -> next = Restore /\ L.line = Root
         [] f.profile = "sweep" ->
              \/ L.line = Root /\ next \in {Epoch, Restore}
              \/ L.line = Restore /\ next = RestoreAgain
         [] f.profile = "fork" ->
              \/ L.line = Root /\ next = Fork
              \/ L.line = Fork /\ next = Sibling
         [] f.profile = "loss" ->
              \/ L.line = Root /\ next = Loss
              \/ L.line = Loss /\ next = LossAgain
         [] f.profile = "rebuild" -> L.line = Root /\ next = Restore
         [] f.profile = "stale-seal" ->
              \/ L.line = Root /\ next = Restore
              \/ L.line = Restore /\ next = RestoreAgain
         [] f.profile = "stamp-race" ->
              \/ L.line = Root /\ next = Restore
              \/ L.line = Restore /\ next = Fork /\ f.cell.line = Root
         [] OTHER -> FALSE
    /\ (Active \/ (f.profile = "stale-seal" /\ L.phase = "seal")
          \/ (f.profile = "stamp-race" /\ f.stampDecision # NoStamp
              /\ f.cell.line = Root /\ "rebuild" \in f.faults))
    /\ LET orphan == IF undo /\ L.order.stage # "idle" THEN {L.order.key} ELSE {}
           replay == IF ~undo /\ L.order.stage \in {"assigned", "children"}
                     THEN L.order.stage ELSE "none"
           clean == [d \in Dbs |-> [Db(d) EXCEPT !.handoffs = @ \ orphan]]
       IN /\ (~undo \/ f.profile = "rewind")
          /\ f' = [f EXCEPT !.ledger.line = next, !.ledger.remembered = Root,
                     !.ledger.pos = IF next = Epoch THEN @ ELSE 1,
                     !.ledger.phase = "swap", !.ledger.oldWinner = f.cell,
                     !.ledger.replayOrder = replay,
                     !.ledger.order = IF undo THEN IdleOrder ELSE @,
                     !.data = IF Bug("omit_orphan_join") THEN @ ELSE clean,
                     !.voids = @ \cup orphan]

KnownSealedId(next) == IdRange(next[1]) \subseteq f.cell.retired
CanSwap(next, force) ==
    /\ ~KnownSealedId(next)
    /\ (Dominates(next, f.cell.line) \/ force \/ Bug("unconditional_swap"))
    /\ (L.remembered = f.cell.line \/ ~Bug("equality_swap"))
Swap ==
    /\ L.phase = "swap" /\ f.storeUp
    /\ LET force == f.profile = "fork" /\ L.line = Sibling /\ f.cell.line = Fork
           range == {l \in Lineages :
               \/ l \in f.cell.retired
               \/ Below(l, L.line)
               \/ l[1] # L.line[1] /\ l[1] \in (UNION {f.directory[d] : d \in Dbs}
                     \cup Predecessors(L.line) \cup {f.cell.line[1]})}
           next == IF L.line = f.cell.line THEN f.cell
                   ELSE Cell(Authority(f.cell.generation + 1, L.line), range)
       IN /\ CanSwap(L.line, force)
          /\ f' = [f EXCEPT !.cell = next, !.ledger.issued = Issuer(next),
                           !.ledger.phase = CASE Bug("skip_sweep") -> "work"
                                              [] Bug("act_before_stamp") -> "reseat"
                                              [] OTHER -> "stamp"]

CompetingLedger ==
    /\ f.profile = "fork" /\ f.cell.line = Fork /\ f.storeUp
    /\ LET allowed == CanSwap(Sibling, FALSE)
       IN f' = Audit(f, "competing-swap", ~allowed)

CheckStamp(stamp) ==
    /\ f.storeUp
    /\ (Bug("stamp_unchecked_issuer")
          \/ (RegisterRefusal(Issuer(stamp)) = "applied" /\ stamp = f.cell))

StampIn(st, d, stamp) ==
    [st EXCEPT !.data[d] = WithStamp(@, stamp), !.stamped = @ \cup {stamp},
               !.directory[d] = @ \cup {stamp.line[1]}]

Stamp ==
    /\ L.phase = "stamp"
    /\ LET d == LedgerDb(L.line)
       IN /\ Up(d) /\ L.issued = Issuer(f.cell) /\ CheckStamp(f.cell) /\ FloorAllows(d, L.issued)
          /\ f' = StampIn([f EXCEPT !.ledger.phase = "stamp-check"], d, f.cell)

RetrySwap ==
    /\ L.phase \in {"stamp", "stamp-check"}
    /\ RegisterRefusal(L.issued) = "register-behind"
    /\ f' = [f EXCEPT !.ledger.phase = "swap"]

RecheckStamp ==
    /\ L.phase = "stamp-check" /\ RegisterRefusal(L.issued) = "applied"
    /\ f' = [f EXCEPT !.ledger.phase = "reseat"]

\* The local append can be delayed after the linearizable decision.
ReadStamp ==
    /\ f.profile = "stamp-race" /\ L.phase = "stamp" /\ L.line = Restore
    /\ f.stampDecision = NoStamp /\ "rebuild" \notin f.faults
    /\ L.issued = Issuer(f.cell) /\ CheckStamp(f.cell)
    /\ f' = [f EXCEPT !.directory[LedgerDb(L.line)] = @ \cup {L.line[1]},
                       !.stampDecision = f.cell]

AppendReadStamp ==
    /\ f.stampDecision # NoStamp
    /\ LET d == LedgerDb(f.stampDecision.line)
           issuer == Issuer(f.stampDecision)
           phase == IF L.phase = "stamp" /\ L.issued = issuer THEN "stamp-check" ELSE L.phase
       IN /\ Up(d) /\ FloorAllows(d, issuer)
          /\ f' = StampIn([f EXCEPT !.stampDecision = NoStamp, !.ledger.phase = phase],
                          d, f.stampDecision)

Reseat ==
    /\ L.phase = "reseat" /\ f.ledgerUp
    /\ LET n == L.pos + 1
           replay == L.replayOrder
           order == IF replay = "none" THEN L.order
                    ELSE Order(L.order.kind, <<L.line, n>>, replay)
           at == IF Bug("reuse_lineage_key") THEN Root
                 ELSE IF Bug("omit_epoch_key") THEN <<L.line[1], L.line[2], 0>>
                 ELSE L.line
           seats == IF replay = "assigned" THEN L.held \ Sources(L.order.kind) ELSE L.held
           nextOrder == IF Bug("skip_topology_reissue") THEN L.order ELSE order
       IN f' = Audit(Audit([f EXCEPT !.ledger.pos = n, !.ledger.values = SlotsAt(n),
                        !.ledger.order = nextOrder, !.tenures = @ \cup NewTenures(at, seats, n),
                        !.acted = @ \cup {L.issued}, !.ledger.phase = "list"],
                    "lineage-key", at = L.line),
                    "topology-reissue", replay = "none" \/ nextOrder.key[1] = L.line)

ListTargets ==
    /\ L.phase = "list" /\ f.storeUp
    /\ LET listed == {d \in Dbs : f.directory[d] # {} /\ Db(d).life # "disposed"}
           tail == IF Bug("roster_only_sweep") THEN {} ELSE listed
       IN f' = [f EXCEPT !.ledger.targets = A \cup tail, !.ledger.done = {},
                         !.ledger.phase = "seal"]

SealRanges(d) ==
    LET ids == (f.directory[d] \ {L.line[1]})
        scopes == {IdRange(id) : id \in ids} \cup {OlderRange(L.line)}
    IN UNION scopes

\* The range and issuer are judged against the same register. The floor is
\* checked at the local append, including for previously judged requests.
CheckSeal(range, issuer) ==
    /\ (RegisterRefusal(issuer) = "applied" \/ (f.storeUp /\ Bug("mutual_sealing")))
    /\ (range \subseteq f.cell.retired \/ Bug("mutual_sealing"))

SweepSeal(d) ==
    /\ L.phase = "seal" /\ d \in L.targets \ L.done /\ Up(d)
    /\ LET range == SealRanges(d)
           seal == IF Bug("exact_prefix_seal") THEN range \cap {Root}
                   ELSE IF Bug("skip_other_ids") THEN range \ IdRange(1)
                   ELSE range
       IN /\ CheckSeal(range, L.issued) /\ CheckStamp(f.cell) /\ FloorAllows(d, L.issued)
          /\ f' = StampIn([f EXCEPT !.data[d].seals = @ \cup seal, !.ledger.done = @ \cup {d}],
                          d, f.cell)

OldSweep(d) ==
    /\ f.profile = "stale-seal" /\ L.oldWinner.line = Restore
    /\ f.cell.line = RestoreAgain /\ Up(d)
    /\ L.phase \in {"stamp", "stamp-check", "reseat", "list", "seal"}

SupersededSeal(d) ==
    /\ OldSweep(d)
    /\ LET range == OlderRange(L.oldWinner.line)
           issuer == Issuer(L.oldWinner)
       IN /\ CheckSeal(range, issuer) /\ FloorAllows(d, issuer)
          /\ ~(range \subseteq Db(d).seals)
          /\ f' = Audit([f EXCEPT !.data[d] = [WithIssuer(@, issuer) EXCEPT
                                      !.seals = @ \cup range, !.pos = @ + 1]],
                        "superseded-mutation", issuer = Issuer(f.cell))

SupersededStamp(d) ==
    /\ OldSweep(d)
    /\ CheckStamp(L.oldWinner) /\ FloorAllows(d, Issuer(L.oldWinner))
    /\ L.oldWinner.generation > Db(d).stamp.generation
    /\ f' = Audit(StampIn(f, d, L.oldWinner), "superseded-mutation",
                  Issuer(L.oldWinner) = Issuer(f.cell))

PrepareOldSeal ==
    /\ f.profile = "stale-seal" /\ L.line = Restore /\ L.phase = "seal"
    /\ K \in L.targets \ L.done /\ f.sealDecision = NoDecision
    /\ LET range == SealRanges(K)
       IN /\ CheckSeal(range, L.issued)
          /\ f' = [f EXCEPT !.sealDecision = [stamp |-> f.cell, range |-> range,
                                             retired |-> f.cell.retired]]

StaleAppend ==
    /\ f.sealDecision # NoDecision /\ Up(K)
    /\ LET decision == f.sealDecision
           issuer == Issuer(decision.stamp)
       IN /\ issuer # Issuer(f.cell) /\ FloorAllows(K, issuer)
          /\ f' = Audit(
                    StampIn([f EXCEPT !.sealDecision = NoDecision,
                                     !.data[K].seals = @ \cup decision.range], K, decision.stamp),
                    "late-append", decision.range \subseteq decision.retired
                                  /\ issuer[1] >= Db(K).stampFloor)

CompetingSeal(d) ==
    /\ f.profile = "fork" /\ f.cell.line = Fork /\ Up(d)
    /\ LET range == IdRange(Fork[1])
           issuer == Authority(f.cell.generation, Sibling)
       IN /\ CheckSeal(range, issuer)
          /\ f' = Audit([f EXCEPT !.data[d].seals = @ \cup range],
                        "superseded-mutation", issuer = Issuer(f.cell))

SealComplete ==
    /\ L.phase = "seal" /\ L.targets \subseteq L.done
    /\ f' = [f EXCEPT !.ledger.phase = "admit"]

SweepComplete ==
    /\ L.phase = "admit"
    /\ \A d \in A : Db(d).life = "admitted" /\ L.line \in Db(d).confirms
    /\ f' = [f EXCEPT !.ledger.phase = "work"]

DisposeOutside(d) ==
    /\ f.profile = "sweep" /\ Db(d).life = "outside" /\ f.pending # d
    /\ f' = [f EXCEPT !.data[d].life = "disposed", !.directory[d] = {},
                      !.ledger.targets = @ \ {d}, !.ledger.done = @ \ {d}]

\* Roots include parked databases and the ledger. The model retains the
\* authority pair of each appended mutation, including after incarnation changes.
LiveRoots == {d \in Dbs : Db(d).life # "disposed"}
RecoveredIssuers(roots) == UNION {Db(d).issued : d \in roots}
RootStamps(roots) == {Db(d).stamp : d \in roots} \ {NoStamp}
StampedIssuers(stamps) == {Issuer(stamp) : stamp \in stamps}

RecoverCell(roots) ==
    LET stamps == RootStamps(roots)
        issued == RecoveredIssuers(roots)
        confirms == UNION {Db(d).confirmIssuers : d \in roots}
        generation == IF Bug("rebuild_by_confirm")
                      THEN MaxOf({0} \cup {issuer[1] : issuer \in confirms})
                      ELSE MaxOf({0} \cup {stamp.generation : stamp \in stamps}
                                      \cup {issuer[1] : issuer \in issued}
                                      \cup {Db(d).stampFloor : d \in roots})
        topStamps == {stamp \in stamps : stamp.generation = generation}
        sources == IF Bug("rebuild_by_confirm") THEN confirms \cup {Genesis}
                   ELSE IF topStamps # {} THEN StampedIssuers(topStamps)
                   ELSE issued \cup {Genesis}
        issuer == CHOOSE candidate \in sources : candidate[1] = generation
        sealed == UNION {Db(d).seals : d \in roots}
        retired == IF Bug("rebuild_by_confirm") THEN sealed
                   ELSE sealed \cup UNION {stamp.retired : stamp \in topStamps}
    IN Cell(issuer, retired)

CellRebuild ==
    /\ "rebuild" \notin f.faults /\ f.storeUp
    /\ (f.profile = "cold"
          \/ (f.profile = "rebuild" /\ L.phase \in {"stamp", "stamp-check", "reseat"})
          \/ (f.profile = "stamp-race" /\ L.phase = "stamp" /\ f.stampDecision # NoStamp))
    /\ LET roots == {d \in LiveRoots : ~Db(d).parked \/ ~Bug("skip_cold_roots")}
           rebuilt == RecoverCell(roots)
           directory == [d \in Dbs |-> IF d \in roots THEN LocalIds(d) \cup Db(d).bits ELSE {}]
       IN f' = Audit([f EXCEPT !.cell = rebuilt, !.directory = directory,
                               !.faults = @ \cup {"rebuild"}],
                    "cell-rebuild",
                    \A stamp \in f.stamped :
                        \/ stamp.generation < rebuilt.generation
                        \/ (Issuer(stamp) = Issuer(rebuilt) /\ stamp.retired \subseteq rebuilt.retired))

\* Pool moves, writer epochs, and account changes preserve this projection.
OrthogonalLifecycle == UNCHANGED f

\* Admission also stamps and seals after a data-only restore or birth.
AdmissionSeal(d) ==
    /\ Up(d) /\ Db(d).life = "admitting" /\ Db(d).page.line = L.line
    /\ LET range == OlderRange(L.line)
                    \cup UNION {IdRange(id) : id \in LocalIds(d) \ {L.line[1]}}
       IN /\ CheckSeal(range, L.issued) /\ CheckStamp(f.cell) /\ FloorAllows(d, L.issued)
          /\ (f.cell.generation > Db(d).stamp.generation \/ ~(range \subseteq Db(d).seals))
          /\ f' = StampIn([f EXCEPT !.data[d].seals = @ \cup range], d, f.cell)

\* Boundary probes cover the refinements that have no distributed state:
\* disjoint ledger/data logs, wire presence and field numbers, and head reads.
\* Bytes, protobuf constructors and the RC7 algebra are Verus obligations.
WireInputs == {"foreign-xact", "absent", "zero", "sealed", "applied-tag",
               "unused-n1", "head-read"}
WireLaw(input) ==
    CASE input = "foreign-xact" -> "refuse"
      [] input \in {"absent", "zero"} -> "invalid"
      [] input = "sealed" -> "top"
      [] input = "applied-tag" -> "12"
      [] input = "unused-n1" -> "legacy-bytes"
      [] OTHER -> "committed-head"

WireDecision(input) ==
    CASE input = "foreign-xact" /\ Bug("foreign_xact") -> "admit"
      [] input = "absent" /\ Bug("absent_means_sealed") -> "top"
      [] input = "zero" /\ Bug("zero_fence") -> "bottom"
      [] input = "applied-tag" /\ Bug("reuse_applied_tag") -> "11"
      [] input = "unused-n1" /\ Bug("n1_extra_checkpoint") -> "fence-bytes"
      [] input = "head-read" /\ Bug("cut_fence_read") -> "historical-cut"
      [] OTHER -> WireLaw(input)

WireProbe(input) ==
    /\ f.profile = "wire" /\ f.probe[1] = "none"
    /\ f' = Audit([f EXCEPT !.probe = <<input, WireDecision(input)>>],
                  "wire-boundary", WireDecision(input) = WireLaw(input))

SweepStep ==
    \/ Swap \/ Stamp \/ RetrySwap \/ RecheckStamp
    \/ Reseat \/ ListTargets \/ SealComplete \/ SweepComplete
    \/ \E d \in Dbs : SweepSeal(d)

AdmissionStep(d) ==
    \/ BeginAdmission(d) \/ EnrollFirst(d, L.line) \/ AdmissionSeal(d)
    \/ ConfirmAdmission(d) \/ RecordAdmission(d)
    \/ \E s \in Slots : AdmissionPage(d, s)

Next ==
    \/ Assign \/ SeatChildren \/ Activate \/ Tick \/ Unassign
    \/ DriverOrLedgerFailover \/ ResumeLedger \/ DataUnavailable \/ ReturnData
    \/ StoreUnavailable \/ ReturnStore \/ RefuseDuringOutage
    \/ PrepareOldConfirm \/ AppendOldConfirm \/ StaleDriverConfirm \/ UnauthorizedConfirm
    \/ CompetingLedger \/ CellRebuild \/ OrthogonalLifecycle
    \/ ReadStamp \/ AppendReadStamp \/ PrepareOldSeal \/ StaleAppend
    \/ SweepStep
    \/ \E next \in Lineages, undo \in BOOLEAN : ChangeLedger(next, undo)
    \/ \E s \in Slots : Transfer(s)
    \/ \E input \in WireInputs : WireProbe(input)
    \/ \E d \in Dbs :
          \/ DataHomeFailover(d) \/ ReadBack(d) \/ RetrySameKey(d) \/ CrossCellMove(d)
          \/ DisposeOutside(d) \/ FirstFenceCrash(d) \/ PlainWake(d)
          \/ OpenEnroll(d) \/ FoldFencesEnrolled(d) \/ Grant(d)
          \/ AdmissionStep(d)
          \/ SupersededSeal(d) \/ SupersededStamp(d) \/ CompetingSeal(d)
          \/ S0(d) \/ S1(d, L.order.key, L.order.kind) \/ RecordS1(d) \/ AbortCleanup(d)
          \/ \E kind \in LifecycleKinds : DataIncarnation(d, kind)
          \/ \E s \in Slots : RaiseSeat(d, s) \/ H3(d, s) \/ Consumer(d, s)
          \/ \E t \in f.tenures :
                 StartCollector(d, t) \/ LiveTenure(d, t) \/ Zombie(d, t) \/ UndoneTenure(d, t)

SafetySpec == Init /\ [][Next]_f

\* Recovery restores eventual availability. Fairness is per D so repeated
\* progress in one database cannot satisfy the fairness obligation of another.
\* Terminal abort after a finite number of progress ticks is weakly fair even
\* with K unavailable. SeatChildren serializes with Unassign as an alternative.
Spec ==
    /\ SafetySpec
    /\ WF_f(ResumeLedger) /\ WF_f(ReturnStore)
    /\ WF_f(SweepStep)
    /\ WF_f(Tick) /\ WF_f(Unassign) /\ WF_f(SeatChildren) /\ WF_f(Activate)
    /\ \A d \in Dbs :
          /\ WF_f(AdmissionStep(d)) /\ WF_f(OpenEnroll(d)) /\ WF_f(FoldFencesEnrolled(d))
          /\ WF_f(ReadBack(d)) /\ WF_f(RecordS1(d)) /\ WF_f(AbortCleanup(d))
          /\ \A s \in Slots : WF_f(RaiseSeat(d, s)) /\ WF_f(H3(d, s))

NoFailure(label) == label \notin f.violations
TH2 ==
    /\ NoFailure("claim") /\ NoFailure("uncommitted-boundary")
    /\ \A d \in Dbs, t \in f.tenures :
          Admits(d, t[1], t[2], t[3]) = ClaimLaw(d, t[1], t[2], t[3])
    /\ \A d \in Dbs, s \in Slots :
          LET r == Db(d).records[s]
          IN (r.inc = Db(d).inc /\ r.at # 0) => r.at <= Db(d).pos
TH3 ==
    \A d \in Dbs, s \in Slots :
         Cardinality({t \in f.tenures : t[2] = s /\ Admits(d, t[1], t[2], t[3])}) <= 1
TH6 == NoFailure("consumer-cut")
TH7 == NoFailure("write-after-s1") /\ NoFailure("cleanup-first")
TH8 == NoFailure("assigned-transfer") /\ NoFailure("topology-reissue")
TH9 ==
    /\ NoFailure("superseded-mutation") /\ NoFailure("competing-swap") /\ NoFailure("late-append")
    /\ ((L.phase = "seal") =>
          \A d \in L.done : SealRanges(d) \subseteq Db(d).seals)
    /\ ((L.phase \in {"admit", "work"} /\ L.line = f.cell.line) =>
          \A d \in Dbs :
            \A l \in (Db(d).confirms \cup (IF f.pending = d THEN {Root} ELSE {})) :
                (Db(d).life # "disposed" /\ l # L.line) => Sealed(d, l))

UniqueStampGeneration ==
    \A a, b \in StampedIssuers(f.stamped) : a[1] = b[1] => a = b

\* Only an unstamped CAS may be lost. Once stamped, an authority cannot
\* regress or share its generation with another lineage.
TH10 ==
    LET stamped == StampedIssuers(f.stamped)
    IN /\ ~KnownSealedId(f.cell.line)
       /\ f.acted \subseteq stamped
       /\ (stamped \cup f.acted) \subseteq RecoveredIssuers(LiveRoots)
       /\ \A issuer \in stamped :
             \/ issuer[1] < f.cell.generation
             \/ issuer = Issuer(f.cell)
       /\ UniqueStampGeneration

TH5AbortBound ==
    /\ NoFailure("early-abort")
    /\ ((Active /\ L.order.stage = "assigned" /\ AbortDue) => CanAbort)

OpenService ==
    /\ (\A d \in Dbs : Up(d) => GrantReady(d))
    /\ (\A d \in Dbs : (Up(d) /\ LocalIds(d) \subseteq Db(d).bits) => OpenEnrollReady(d))
    /\ NoFailure("retryable-outage")
AdmissionDoesNotWaitForRoster ==
    \A d \in Dbs :
        (f.ledgerUp /\ Up(d) /\ Db(d).life = "admitting" /\ Db(d).page.confirmed
         /\ Db(d).page.inc = Db(d).inc /\ Db(d).page.line = L.line) => AdmissionCommitReady(d)
SweepDoesNotWaitForRewoundRows ==
    (L.phase = "swap" /\ f.storeUp /\ Dominates(L.line, f.cell.line)) => CanSwap(L.line, FALSE)
AdmissionCoverage == NoFailure("all-slots") /\ NoFailure("confirm-range") /\ NoFailure("page-incarnation")
IncarnationGate ==
    /\ NoFailure("incarnation-gate") /\ NoFailure("receipt-incarnation") /\ NoFailure("head-join")
FirstAppendEnrolled == NoFailure("append-enrollment") /\ NoFailure("inherited-open")
                         /\ NoFailure("enroll-before-check")
CollectorStartsAtHead == NoFailure("collector-start")
FenceAuthorization == NoFailure("authorization") /\ NoFailure("cell-scope")
LedgerKeyBindsLineage == NoFailure("lineage-key")
HandoffBatchAdmitted == NoFailure("global-mixed")
WireBoundaries == NoFailure("wire-boundary")
CellRebuildPreservesAuthority == NoFailure("cell-rebuild")
NoOrphanS1 ==
    L.order = IdleOrder => \A d \in Dbs : Db(d).handoffs \cap f.voids = {}

Recoverable == \A d \in A : Up(d)
Fencing(s) ==
    /\ Active
    /\ ~(L.order.stage = "assigned" /\ s \in Sources(L.order.kind))
    /\ ~Settled(s)
Assigned(l, q) == L.order.stage = "assigned" /\ L.order.key = <<l, q>>
TH5 ==
    /\ (\A l \in Lineages, q \in 1..4 : Assigned(l, q) ~> ~Assigned(l, q))
    /\ ((<>[](f.ledgerUp /\ f.storeUp /\ Recoverable)) =>
       /\ ((L.phase # "work") ~> Active)
       /\ ((L.order.stage = "assigned") ~> (L.order.stage # "assigned"))
       /\ ((L.order.stage = "children") ~> (L.order.stage # "children"))
       /\ \A d \in Dbs :
             /\ ((Db(d).life = "admitting") ~> (Db(d).life = "admitted"))
             /\ ((d \in A /\ Db(d).ownerOpen # Db(d).open)
                  ~> (Db(d).ownerOpen = Db(d).open))
             /\ ((VoidsIn(d) # {} /\ L.order.stage = "aborted") ~> (VoidsIn(d) = {}))
       /\ (\A s \in Slots : Fencing(s) ~> (Settled(s) \/ L.order.stage = "assigned")))

=============================================================================
