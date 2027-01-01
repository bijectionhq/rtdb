------------------------ MODULE PoolMemberWriteFence ------------------------
\* Who may change a database's log (X-23), and until when: the role of a certificate, the check at the process's own log
\* port, the keepers' check of the access, and the epoch that fences an earlier writer.
\*
\* What ships: Stated, RunsAs and the issued names are identity-records/src/pool_role.rs (Verus pool_role). PortLets is
\* log/src/port.rs Port::changing over adapter_step.rs certified and may_change (Verus log_adapter_steps).
\*
\* The keepers are one log here, which is Logkeeper's contract and no more: a takeover takes the next epoch, and a frame
\* arrives only behind the one before it and only under the epoch that holds the log.
\* A request can arrive long after it was sent, also when its process has stopped or runs as something else. It carries
\* the access of the certificate that it was sent under.
\*
\* A stray is a program outside RTDB that holds a certificate which states no writer's access. No check of ours runs in it.
\* A stolen member's key, and the head store that no keeper guards, are X-27 and outside this model.
\* A trim, an adoption and each end of a log pass the same two checks of access as a takeover and are not told apart.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Processes, MaxEpoch, MaxPos, MaxWire, Defect

ASSUME /\ IsFiniteSet(Processes)
       /\ {MaxEpoch, MaxPos, MaxWire} \subseteq Nat \ {0}
       /\ Defect \in {"none", "misread-certificate", "open-port", "open-keeper", "unfenced-epoch"}

\* proc: what each process runs as and the access that its certificate states.
\* asked: the epoch that it asked for, 0 for none. held: the epoch that it was given. next: the position of its next frame.
VARIABLES proc, asked, held, next
\* wire: the requests that can still arrive.
VARIABLES wire
\* seat: the epoch that holds the log, and who took it. entries: the frames, each with its author.
VARIABLES seat, entries

vars == <<proc, asked, held, next, wire, seat, entries>>

Pools == {"data", "control", "ingress"}
Named == {"none", "follower", "analytical-reader"}
Accesses == {"none", "writer", "reader"}
Certificates == [pool : Pools, named : Named, access : Accesses]

Roles == {"member", "follower", "analytical-reader", "control", "ingress"}

\* The certificate that the issuance function gives a role.
Issued(role) ==
  CASE role = "member" -> [pool |-> "data", named |-> "none", access |-> "writer"]
    [] role \in {"follower", "analytical-reader"} -> [pool |-> "data", named |-> role, access |-> "reader"]
    [] role \in {"control", "ingress"} -> [pool |-> role, named |-> "none", access |-> "none"]

\* The roles that a certificate states: none, or the one whose own certificate has exactly these names.
Stated(c) ==
  {role \in Roles :
     \/ c = Issued(role)
     \/ /\ Defect = "misread-certificate"
        /\ role = "follower" /\ c.pool = "data" /\ c.named = "follower"}

\* A node and a worker both run as a member, and no certificate tells them apart.
Kinds == {"node", "follower", "analytical-reader", "control", "ingress"}
RunsAs(kind) == IF kind = "node" THEN "member" ELSE kind

Down == [kind |-> "down", access |-> "none"]

Author == [by : Processes, kind : Kinds \cup {"stray"}, access : Accesses]
Requests == [from : Author, change : {"takeover", "append"}, epoch : 1..MaxEpoch, at : 0..MaxPos]

Nobody == [epoch |-> 0, kind |-> "none", access |-> "none"]

TypeOK ==
  /\ proc \in [Processes -> [kind : Kinds \cup {"stray", "down"}, access : Accesses]]
  /\ asked \in [Processes -> 0..MaxEpoch]
  /\ held \in [Processes -> 0..MaxEpoch]
  /\ next \in [Processes -> 0..(MaxPos + 1)]
  /\ wire \subseteq Requests /\ Cardinality(wire) <= MaxWire
  /\ seat \in [epoch : 0..MaxEpoch, kind : Kinds \cup {"stray", "none"}, access : Accesses]
  /\ Len(entries) <= MaxPos
  /\ \A i \in DOMAIN entries : entries[i].from \in Author /\ entries[i].epoch \in 1..MaxEpoch

Init ==
  /\ proc = [p \in Processes |-> Down]
  /\ asked = [p \in Processes |-> 0]
  /\ held = [p \in Processes |-> 0]
  /\ next = [p \in Processes |-> 0]
  /\ wire = {}
  /\ seat = Nobody
  /\ entries = <<>>

-----------------------------------------------------------------------------
\* A process starts under any certificate that it is configured with, but only as what the certificate states.
Start(p) ==
  /\ proc[p] = Down
  /\ \E kind \in Kinds, c \in Certificates :
       /\ RunsAs(kind) \in Stated(c)
       /\ proc' = [proc EXCEPT ![p] = [kind |-> kind, access |-> c.access]]
  /\ UNCHANGED <<asked, held, next, wire, seat, entries>>

StartStray(p) ==
  /\ proc[p] = Down
  /\ \E role \in Roles \ {"member"} :
       proc' = [proc EXCEPT ![p] = [kind |-> "stray", access |-> Issued(role).access]]
  /\ UNCHANGED <<asked, held, next, wire, seat, entries>>

\* What it sent stays on the wire, and its next run may have another role.
Stop(p) ==
  /\ proc[p] # Down
  /\ proc' = [proc EXCEPT ![p] = Down]
  /\ asked' = [asked EXCEPT ![p] = 0]
  /\ held' = [held EXCEPT ![p] = 0]
  /\ next' = [next EXCEPT ![p] = 0]
  /\ UNCHANGED <<wire, seat, entries>>

PortLets(p) ==
  \/ proc[p].kind = "stray"
  \/ proc[p].access = "writer"
  \/ Defect = "open-port"

Send(p, change, epoch, at) ==
  /\ Cardinality(wire) < MaxWire
  /\ wire' = wire \cup
       {[from |-> [by |-> p, kind |-> proc[p].kind, access |-> proc[p].access],
         change |-> change, epoch |-> epoch, at |-> at]}

AskTakeover(p) ==
  /\ proc[p] # Down
  /\ PortLets(p)
  /\ seat.epoch < MaxEpoch
  /\ Send(p, "takeover", seat.epoch + 1, 0)
  /\ asked' = [asked EXCEPT ![p] = seat.epoch + 1]
  /\ UNCHANGED <<proc, held, next, seat, entries>>

\* An append needs the writer that a takeover gave. Nothing tells the process that it has been fenced.
AskAppend(p) ==
  /\ held[p] # 0
  /\ next[p] \in 1..MaxPos
  /\ Send(p, "append", held[p], next[p])
  /\ next' = [next EXCEPT ![p] = next[p] + 1]
  /\ UNCHANGED <<proc, asked, held, seat, entries>>

\* A stray needs no writer. It sends the frame that the log would take next.
StrayAppend(p) ==
  /\ proc[p].kind = "stray"
  /\ seat.epoch # 0
  /\ Len(entries) < MaxPos
  /\ Send(p, "append", seat.epoch, Len(entries) + 1)
  /\ UNCHANGED <<proc, asked, held, next, seat, entries>>

KeeperLets(m) == m.from.access = "writer" \/ Defect = "open-keeper"

\* Exactly one request takes each epoch. The answer reaches its process only while that run still waits for it.
TakeoverArrives(m) ==
  /\ m \in wire /\ m.change = "takeover"
  /\ wire' = wire \ {m}
  /\ IF KeeperLets(m) /\ m.epoch = seat.epoch + 1
     THEN /\ seat' = [epoch |-> m.epoch, kind |-> m.from.kind, access |-> m.from.access]
          /\ IF asked[m.from.by] = m.epoch /\ proc[m.from.by].kind = m.from.kind
             THEN /\ held' = [held EXCEPT ![m.from.by] = m.epoch]
                  /\ next' = [next EXCEPT ![m.from.by] = Len(entries) + 1]
             ELSE UNCHANGED <<held, next>>
     ELSE UNCHANGED <<seat, held, next>>
  /\ UNCHANGED <<proc, asked, entries>>

AppendArrives(m) ==
  /\ m \in wire /\ m.change = "append"
  /\ wire' = wire \ {m}
  /\ entries' =
       IF /\ KeeperLets(m)
          /\ m.epoch = seat.epoch \/ Defect = "unfenced-epoch"
          /\ m.at = Len(entries) + 1
       THEN Append(entries, [from |-> m.from, epoch |-> m.epoch])
       ELSE entries
  /\ UNCHANGED <<proc, asked, held, next, seat>>

IsLost(m) ==
  /\ m \in wire
  /\ wire' = wire \ {m}
  /\ UNCHANGED <<proc, asked, held, next, seat, entries>>

Next ==
  \/ \E p \in Processes :
       Start(p) \/ StartStray(p) \/ Stop(p) \/ AskTakeover(p) \/ AskAppend(p) \/ StrayAppend(p)
  \/ \E m \in wire : TakeoverArrives(m) \/ AppendArrives(m) \/ IsLost(m)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
OnlyMembersWrite ==
  \A i \in DOMAIN entries : entries[i].from.kind = "node" /\ entries[i].from.access = "writer"

OnlyMembersHoldTheLog == seat.epoch # 0 => seat.kind = "node" /\ seat.access = "writer"

\* Our own programs send no change that a keeper would have to refuse for its access.
PortRefusesFirst == \A m \in wire : m.from.kind # "stray" => m.from.access = "writer"

\* An earlier writer adds nothing behind a later one.
EpochsNeverFall == \A i, j \in DOMAIN entries : i < j => entries[i].epoch <= entries[j].epoch

OneWriterPerEpoch ==
  /\ \A i, j \in DOMAIN entries : entries[i].epoch = entries[j].epoch => entries[i].from = entries[j].from
  /\ \A p, q \in Processes : held[p] # 0 /\ held[p] = held[q] => p = q

HeldWasGiven == \A p \in Processes : held[p] <= seat.epoch

TheLogOnlyGrows ==
  [][ /\ seat.epoch <= seat'.epoch
      /\ Len(entries) <= Len(entries')
      /\ \A i \in DOMAIN entries : entries'[i] = entries[i] ]_vars
=============================================================================
