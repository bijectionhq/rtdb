--------------------------- MODULE KeysConcurrency ---------------------------
\* Serialized key custody, keyring lifecycle, lineage-secret leasing, and
\* monotone destruction protocol for rust/crates/keys:
\* key bucket & master-key unwrapping (bucket.rs, media.rs, database_secret.rs, pool_lineage.rs),
\* keyring operations serialized under async locks (keyrings.rs, keyrings/keyring.rs,
\* family_head/recovery.rs), and bounded lease caching/expiration (keyrings/leases.rs,
\* keyrings/lineage_secrets.rs).
EXTENDS Naturals, FiniteSets

CONSTANTS Keys, Workers, MaxLeaseSlots

VARIABLES
  keyState,    \* Lifecycle state of each key/keyring.
  lockOwner,   \* Worker currently holding the per-key async lock, or "none".
  ringGen,     \* Monotonic keyring publication/adoption generation.
  leasedKeys,  \* Keys currently cached in the bounded lease table.
  expiredKeys, \* Subset of leased keys whose lease deadline has elapsed.
  punctured    \* Keys whose backing objects have been punctured after retirement.

vars == <<keyState, lockOwner, ringGen, leasedKeys, expiredKeys, punctured>>

KeyStates == {"absent", "live", "retiring", "destroyed"}

\* PoolKeys::home (pool_keys.rs) holds the mutex across PublicationKeyHome::open.
\* The worker that opens a home names its identity. A cache hit clones that identity.
AskHome(h, w) ==
  IF h.owner # "none" THEN h
  ELSE IF h.cached # "none" THEN [h EXCEPT !.answer[w] = h.cached]
  ELSE [h EXCEPT !.owner = w, !.opens = @ + 1]

\* An error or cancellation drops the lock without publishing a home.
FinishOpen(h, ok) ==
  IF h.owner = "none" THEN h
  ELSE IF ok THEN [h EXCEPT !.cached = h.owner, !.answer[h.owner] = h.owner, !.owner = "none"]
  ELSE [h EXCEPT !.owner = "none"]

SharedPoolHome ==
  \A first \in Workers, ok \in BOOLEAN :
    \A second \in Workers \ {first} :
      LET empty == [owner |-> "none", cached |-> "none", opens |-> 0,
                    answer |-> [w \in Workers |-> "none"]]
          opening == AskHome(empty, first)
          contended == AskHome(opening, second)
          released == FinishOpen(contended, ok)
          acquired == AskHome(released, second)
          ready == FinishOpen(acquired, TRUE)
          again == AskHome(ready, first)
          identity == IF ok THEN first ELSE second
      IN /\ contended = opening
         /\ released.owner = "none"
         /\ released.cached = (IF ok THEN first ELSE "none")
         /\ released.answer[first] = released.cached
         /\ acquired.owner = (IF ok THEN "none" ELSE second)
         /\ again.opens = (IF ok THEN 1 ELSE 2)
         /\ again.cached = identity /\ again.owner = "none"
         /\ again.answer[first] = identity /\ again.answer[second] = identity

\* of_recovery (media.rs) polls the read before its timer. Silence says nothing of the settings, while
\* a refusal that no retry ends is an answer.
RecoveryRead(readyAt, limit, reply) ==
  IF readyAt <= limit THEN [answer |-> reply, at |-> readyAt]
  ELSE [answer |-> "silent", at |-> limit]

\* An open without evidence goes on, and every change then reads the recovery region again.
RecoveryOutage ==
  \A opening, changing \in 0..2, reply \in {"fit", "refused", "transient"} :
    LET first == RecoveryRead(opening, 1, reply)
        again == RecoveryRead(changing, 1, reply)
        opened == first.answer # "refused"
        stated == first.answer = "fit"
        changed == opened /\ (stated \/ again.answer = "fit")
    IN /\ first.at <= 1 /\ again.at <= 1
       /\ (opening = 2 => opened /\ ~stated)
       /\ (opened <=> (reply # "refused" \/ opening = 2))
       /\ (changed <=> (reply = "fit" /\ (opening <= 1 \/ changing <= 1)))

\* PublicationKeyHome::standing (keyrings/lineage_secrets.rs) lets the primary decide. Only where it holds
\* nothing is the secondary asked, polled before its timer. "absent" alone lets a caller draw a key.
StandingKey(primary, secondary, readyAt, limit) ==
  IF primary # "absent" THEN primary
  ELSE IF readyAt > limit \/ secondary \in {"absent", "outage"} THEN "absent"
  ELSE IF secondary = "live" THEN "diverged" ELSE "refused"

StandingKeyDecides ==
  \A primary \in {"absent", "live", "retired"}, readyAt \in 0..2,
     secondary \in {"absent", "live", "fault", "outage"} :
    LET told == StandingKey(primary, secondary, readyAt, 1)
    IN /\ (told = "absent") <=>
            (primary = "absent" /\ (readyAt = 2 \/ secondary \in {"absent", "outage"}))
       /\ (primary # "absent") => (\A late \in 0..2 : StandingKey(primary, secondary, late, 1) = primary)
       /\ (told = "diverged") <=> (primary = "absent" /\ secondary = "live" /\ readyAt <= 1)

TypeOK ==
  /\ keyState \in [Keys -> KeyStates]
  /\ lockOwner \in [Keys -> Workers \cup {"none"}]
  /\ ringGen \in [Keys -> 0..2]
  /\ leasedKeys \subseteq Keys
  /\ expiredKeys \subseteq Keys
  /\ punctured \subseteq Keys

Init ==
  /\ keyState = [k \in Keys |-> "absent"]
  /\ lockOwner = [k \in Keys |-> "none"]
  /\ ringGen = [k \in Keys |-> 0]
  /\ leasedKeys = {}
  /\ expiredKeys = {}
  /\ punctured = {}

AcquireLock(w, k) ==
  /\ lockOwner[k] = "none"
  /\ lockOwner' = [lockOwner EXCEPT ![k] = w]
  /\ UNCHANGED <<keyState, ringGen, leasedKeys, expiredKeys, punctured>>

ReleaseLock(w, k) ==
  /\ lockOwner[k] = w
  /\ lockOwner' = [lockOwner EXCEPT ![k] = "none"]
  /\ UNCHANGED <<keyState, ringGen, leasedKeys, expiredKeys, punctured>>

CreateKey(w, k) ==
  /\ lockOwner[k] = w
  /\ keyState[k] = "absent"
  /\ keyState' = [keyState EXCEPT ![k] = "live"]
  /\ ringGen' = [ringGen EXCEPT ![k] = 1]
  /\ UNCHANGED <<lockOwner, leasedKeys, expiredKeys, punctured>>

AdoptOrPublish(w, k) ==
  /\ lockOwner[k] = w
  /\ keyState[k] = "live"
  /\ ringGen[k] < 2
  /\ ringGen' = [ringGen EXCEPT ![k] = @ + 1]
  /\ UNCHANGED <<keyState, lockOwner, leasedKeys, expiredKeys, punctured>>

LeaseKey(w, k) ==
  /\ lockOwner[k] = w
  /\ keyState[k] = "live"
  /\ k \notin leasedKeys
  /\ Cardinality(leasedKeys) < MaxLeaseSlots
  /\ leasedKeys' = leasedKeys \cup {k}
  /\ expiredKeys' = expiredKeys \ {k}
  /\ UNCHANGED <<keyState, lockOwner, ringGen, punctured>>

MarkLeaseExpired(k) ==
  /\ k \in leasedKeys
  /\ k \notin expiredKeys
  /\ expiredKeys' = expiredKeys \cup {k}
  /\ UNCHANGED <<keyState, lockOwner, ringGen, leasedKeys, punctured>>

ExpireLeases ==
  /\ expiredKeys # {}
  /\ leasedKeys' = leasedKeys \ expiredKeys
  /\ expiredKeys' = {}
  /\ UNCHANGED <<keyState, lockOwner, ringGen, punctured>>

BeginRetire(w, k) ==
  /\ lockOwner[k] = w
  /\ keyState[k] = "live"
  /\ keyState' = [keyState EXCEPT ![k] = "retiring"]
  /\ leasedKeys' = leasedKeys \ {k}
  /\ expiredKeys' = expiredKeys \ {k}
  /\ UNCHANGED <<lockOwner, ringGen, punctured>>

FinishDestroyAndPuncture(w, k) ==
  /\ lockOwner[k] = w
  /\ keyState[k] = "retiring"
  /\ keyState' = [keyState EXCEPT ![k] = "destroyed"]
  /\ punctured' = punctured \cup {k}
  /\ leasedKeys' = leasedKeys \ {k}
  /\ expiredKeys' = expiredKeys \ {k}
  /\ UNCHANGED <<lockOwner, ringGen>>

Next ==
  \/ ExpireLeases
  \/ (\E k \in Keys : MarkLeaseExpired(k))
  \/ (\E w \in Workers, k \in Keys :
        \/ AcquireLock(w, k)
        \/ ReleaseLock(w, k)
        \/ CreateKey(w, k)
        \/ AdoptOrPublish(w, k)
        \/ LeaseKey(w, k)
        \/ BeginRetire(w, k)
        \/ FinishDestroyAndPuncture(w, k))

Spec == Init /\ [][Next]_vars /\ WF_vars(ExpireLeases)

\* Safety invariants.
DestroyedNeverLeased ==
  \A k \in Keys : keyState[k] = "destroyed" => k \notin leasedKeys

RetiringNeverLeased ==
  \A k \in Keys : keyState[k] = "retiring" => k \notin leasedKeys

PunctureImpliesDestroyed ==
  \A k \in punctured : keyState[k] = "destroyed"

LeaseCapacityBounded ==
  Cardinality(leasedKeys) <= MaxLeaseSlots

ExpiredSubsetOfLeased ==
  expiredKeys \subseteq leasedKeys

\* Temporal safety & liveness properties.
KeyMonotoneDestroyed ==
  [][\A k \in Keys : keyState[k] = "destroyed" => keyState'[k] = "destroyed"]_vars

GenerationMonotone ==
  [][\A k \in Keys : ringGen'[k] >= ringGen[k]]_vars

ExpiredLeasesReclaimed ==
  (expiredKeys # {}) ~> (expiredKeys = {})
=============================================================================
