import RTDB.System.Compose.LogkeeperJournal

set_option autoImplicit false

/-!
# A concrete run of the Logkeeper-backed backend

**For Bijection only.** `states`, `acts` and `moves` number an epoch by the version of the register, which production does not.
RTDB uses `RecordedWitness` instead. They stay while Bijection's pin of RTDB imports them, and go when that pin has moved.
The keeper states and steps are shared by both.

One log trace of `LogkeeperJournal.backend hash [] home others`, one `Act` per log action, for the
flagship witness. Every keeper state is a concrete term built step by step from `Sys.init`, so
slot, version and answer facts close by evaluation (`rfl`).

The trace (`states`, `acts`, `moves`, `initial`):

| acts | keeper step | what it is |
|---|---|---|
| 0 to 4 | `createKey`, `genesis`, `createMember` x3 | segment 1 prepared (`keep`) |
| 5 | `wake` | the writer's claim, `claimRequest` (`claim_held`: cover = genesis base - 1 = 0) |
| 6 to 9 | `write`, `accept` x2, `commit` | first transaction, `firstAppend`, committed at 1 |
| 10 to 13 | `write`, `accept` x2, `commit` | second transaction, `secondAppend`, committed at 2 |
| 14 to 17 | `invoke`, `respond` x2, `answerQuorum` | one fresh read round for `headRequest`, the successor's head inquiry, answered 2 (`fresh_head`, `head_answers`); the journal observes that reply (`head_observed`), it covers both acknowledged appends (`head_covers`), and it gives the successor register version 1, which its claim proposes (`successor_learns_version`) |
| 18 to 21 | `createKey`, `genesis`, `fence` x2 | the successor's segment 2 prepared, segment 1 fenced |
| 22 | `sealTo` | writer replacement through `Heads::seal`: the successor's claim `successorClaim` (`successor_held`: cover 2, `sealed_one`) |
| 23 | `reclaim 2` | RTDB releases its floor to 2 over the sealed checkpoint (`checkpoint_verified`, `checkpoint_covers`) |
| 24, 25 | `trim` x2 | keepers 1 and 2 trim segment 1 through 2 under that checkpoint |
| 26 on | `idle` | |

Every request is issuable by its session. The head inquiry is the successor's (seen 0, applied 0):
the writer cannot issue the lost-ack inquiry itself, since once it claims its session has seen
epoch 1, and the successor cannot claim epoch 2 without first observing register version 1.

The frames, the database, and the two sessions are the caller's (`Scene`). `floor_mono` and
`reclaimed` apply to any deployment run whose log component follows this trace.
-/

namespace RTDB.System.Compose.LogkeeperWitness

open _root_.Logkeeper.Ideal
open LogkeeperJournal

variable {V D : Type}

/-- The keeper system the backend runs: members, writers and keys are naturals. -/
abbrev Keeper (V : Type) := Sys Nat Nat (Database.Slot V) Nat

/-- The log service of the backend. -/
abbrev Svc (V : Type) := Service Nat V Nat

/-- The chain digest: the list of records, newest first. -/
def hash : ChainHash (List (Database.Slot V)) (Database.Slot V) := .all fun d r => r :: d

theorem inj : ChainInjective (hash (V := V)) :=
  .of_all fun _ _ _ _ h => (List.cons.inj h).symm

/-- A record function compared with itself needs no hashed input. -/
theorem agrees (H : ChainHash D (Database.Slot V)) (d0 : D) (f : Nat → Database.Slot V) (n : Nat) :
    Compared H d0 f f n :=
  .inl fun _ _ _ => rfl

/-- The writer's segment: keepers 1, 2, 3, base 1. -/
def genesis1 : Genesis Nat Nat where
  writer := 1
  base := 1
  members := [1, 2, 3]
  lastAllowed := 7
  maxRecords := 7
  validCutoff := by decide
  nodup := by decide

/-- The successor's segment: the same keepers, continuing after position 2. -/
def genesis2 : Genesis Nat Nat where
  writer := 2
  base := 3
  members := [1, 2, 3]
  lastAllowed := 9
  maxRecords := 7
  validCutoff := by decide
  nodup := by decide

/-- Keepers 1 and 2, a majority of three. -/
def votes (k : Nat) : Bool := decide (k = 1 ∨ k = 2)

theorem majority : Quorum genesis1.members votes := by
  unfold Quorum
  decide

/-- What the caller fixes: the served database, the writer's and the successor's sessions, and
the frames of the two transactions. -/
structure Scene (V : Type) where
  home : DatabaseId
  writer : SessionId
  successor : SessionId
  first : Core.Framed V
  second : Core.Framed V

/-! ## Keeper step targets, as the `Step` constructors state them -/

def createKeyAt (s : Keeper V) (S k : Nat) (expected : Option Nat) : Keeper V :=
  { s with
    keys := upd s.keys S (.live k),
    kmade := upd s.kmade S (some (k, s.now)), keyExpected := upd s.keyExpected S expected,
    drawn := k :: s.drawn, now := s.now + 1 }

def genesisAt (s : Keeper V) (S : Nat) (g : Genesis Nat Nat) (pre : Nat → Database.Slot V) :
    Keeper V :=
  { s with
    gen := upd s.gen S (some g), log := upd s.log S pre,
    wlen := upd s.wlen S (g.base - 1), wcommit := upd s.wcommit S 0,
    acc := fun k T => if T = S then g.base - 1 else s.acc k T,
    aacc := fun k T => if T = S then g.base - 1 else s.aacc k T,
    created := fun k T => if T = S then false else s.created k T,
    trimBase := fun k T => if T = S then g.base else s.trimBase k T,
    fenced := fun k T => if T = S then false else s.fenced k T,
    cseen := fun k T => if T = S then 0 else s.cseen k T,
    now := s.now + 1 }

def createMemberAt (s : Keeper V) (k S : Nat) : Keeper V :=
  { s with
    created := fun k' T => if k' = k ∧ T = S then true else s.created k' T,
    now := s.now + 1 }

def wakeAt (s : Keeper V) (S' : Nat) : Keeper V :=
  { s with
    head := .hot S', ver := s.ver + 1,
    installed := upd s.installed S' (some s.now),
    hotAt := upd s.hotAt s.ver (some S'), now := s.now + 1 }

def acceptAt (s : Keeper V) (k S pos : Nat) : Keeper V :=
  { s with
    acc := fun k' T => if k' = k ∧ T = S then pos else s.acc k' T,
    aacc := fun k' T => if k' = k ∧ T = S then pos else s.aacc k' T,
    cseen := fun k' T => if k' = k ∧ T = S then max (s.cseen k S) (s.wcommit S)
      else s.cseen k' T,
    now := s.now + 1 }

def commitAt (s : Keeper V) (S c : Nat) (A : Nat → Bool) : Keeper V :=
  { s with
    wcommit := upd s.wcommit S c,
    facts := ⟨S, c, A, s.now, .writer⟩ :: s.facts, now := s.now + 1 }

def respondAt (s : Keeper V) (r k S : Nat) : Keeper V :=
  { s with
    resp := fun r' k' => if r' = r ∧ k' = k
      then some ⟨S, s.acc k S, s.cseen k S, s.fenced k S⟩ else s.resp r' k',
    now := s.now + 1 }

def answerQuorumAt (s : Keeper V) (r S : Nat) (Q : Nat → Bool) (x : Nat) : Keeper V :=
  { s with
    ans := upd s.ans r (some (x, s.now)),
    facts := ⟨S, x, Q, s.now, .reader⟩ :: s.facts, now := s.now + 1 }

def fenceAt (s : Keeper V) (k S : Nat) : Keeper V :=
  { s with
    fenced := fun k' T => if k' = k ∧ T = S then true else s.fenced k' T,
    now := s.now + 1 }

def sealToAt (s : Keeper V) (S : Nat) (F : Nat → Bool) (E : Nat) (nx : _root_.Logkeeper.Ideal.Next (Database.Slot V))
    (destination : Nat) : Keeper V :=
  { s with
    head := nx.toHead E, group := nx.groupAfter s.group destination, ver := s.ver + 1,
    sealed := upd s.sealed S (some ⟨E, F, s.now⟩),
    installed := nx.install s.now s.installed,
    hotAt := nx.recordHotCAS s.ver s.hotAt,
    hotTerminal := nx.terminalRequest,
    hist := s.log S, frontier := E, now := s.now + 1 }

def trimAt (s : Keeper V) (k S through : Nat) : Keeper V :=
  { s with
    trimBase := fun k' T => if k' = k ∧ T = S then through + 1 else s.trimBase k' T,
    now := s.now + 1 }

/-- A genesis declaring a fresh segment is quiet. -/
theorem quiet_genesis (s : Keeper V) (S : Nat) (g : Genesis Nat Nat) (pre : Nat → Database.Slot V)
    (fresh : s.gen S = none) : Quiet s (genesisAt s S g pre) := by
  refine ⟨fun T declared => ?_, rfl⟩
  show upd s.wlen S (g.base - 1) T = s.wlen T
  rw [upd_apply]
  split
  · next same =>
    subst same
    exact absurd fresh declared.2
  · rfl

/-! ## The keeper states -/

section States

variable (c : Scene V)

def k0 : Keeper V := Sys.init (fun _ => none) (fun _ _ => none)
def k1 : Keeper V := createKeyAt (k0 (V := V)) 1 0 none
def k2 : Keeper V := genesisAt (k1 (V := V)) 1 genesis1 (fun _ => none)
def k3 : Keeper V := createMemberAt (k2 (V := V)) 1 1
def k4 : Keeper V := createMemberAt (k3 (V := V)) 2 1
def k5 : Keeper V := createMemberAt (k4 (V := V)) 3 1
def k6 : Keeper V := wakeAt (k5 (V := V)) 1
def k7 : Keeper V := written (k6 (V := V)) 1 (some c.first)
def k8 : Keeper V := acceptAt (k7 c) 1 1 1
def k9 : Keeper V := acceptAt (k8 c) 2 1 1
def k10 : Keeper V := commitAt (k9 c) 1 1 votes
def k11 : Keeper V := written (k10 c) 1 (some c.second)
def k12 : Keeper V := acceptAt (k11 c) 1 1 2
def k13 : Keeper V := acceptAt (k12 c) 2 1 2
def k14 : Keeper V := commitAt (k13 c) 1 2 votes
def k15 : Keeper V := invoked (k14 c) 0
def k16 : Keeper V := respondAt (k15 c) 0 1 1
def k17 : Keeper V := respondAt (k16 c) 0 2 1
def k18 : Keeper V := answerQuorumAt (k17 c) 0 1 votes 2
def k19 : Keeper V := createKeyAt (k18 c) 2 1 none
def k20 : Keeper V := genesisAt (k19 c) 2 genesis2 ((k19 c).log 1)
def k21 : Keeper V := fenceAt (k20 c) 1 1
def k22 : Keeper V := fenceAt (k21 c) 2 1
def k23 : Keeper V := sealToAt (k22 c) 1 votes 2 (.hot 2) 0
def k24 : Keeper V := trimAt (k23 c) 1 1 2
def k25 : Keeper V := trimAt (k24 c) 2 1 2

/-! ## The requests -/

def claimRequest : Request := ⟨c.home, c.writer, .claim 1 Writer.Guard.none 0⟩
def firstAppend : Request := ⟨c.home, c.writer, .append 1 1 0 c.first.stored.digest⟩
def secondAppend : Request := ⟨c.home, c.writer, .append 1 2 0 c.second.stored.digest⟩
/-- The successor's head inquiry: seen 0, applied 0, invocation 0. -/
def headRequest : Request := ⟨c.home, c.successor, .head 0 0 0⟩
def successorClaim : Request := ⟨c.home, c.successor, .claim 2 Writer.Guard.none 1⟩

/-- The checkpoint the seal makes verifiable: segment 1 through its recovered end 2. -/
def checkpoint (H : ChainHash D (Database.Slot V)) (d0 : D) :
    _root_.Logkeeper.Ideal.Checkpoint D (Database.Slot V) :=
  ⟨2, chainTo H d0 ((k22 c).log 1) 2, (k22 c).log 1, .sealed 1⟩

end States

/-! ## The keeper steps

Each step holds for every chain digest and genesis value. The run compares a record function only with
itself (`agrees`), so it asks nothing of the digest and its hashed inputs can be any set. -/

section Steps

variable (c : Scene V) {H : ChainHash D (Database.Slot V)} {d0 : D}

theorem step0 : Step H d0 (k0 (V := V)) k1 :=
  Step.createKey _ 1 0 none rfl (by simp [k0, Sys.init])

theorem step1 : Step H d0 (k1 (V := V)) k2 :=
  Step.genesis _ 1 genesis1 (fun _ => none) rfl (by decide)

theorem step2 : Step H d0 (k2 (V := V)) k3 :=
  Step.createMember _ 1 1 genesis1 rfl (by decide) rfl rfl

theorem step3 : Step H d0 (k3 (V := V)) k4 :=
  Step.createMember _ 2 1 genesis1 rfl (by decide) rfl rfl

theorem step4 : Step H d0 (k4 (V := V)) k5 :=
  Step.createMember _ 3 1 genesis1 rfl (by decide) rfl rfl

theorem served5 : Serves H d0 (claimRequest c) (k5 (V := V)) k6 :=
  Serves.claim c.home c.writer 1 Writer.Guard.none 0 _ _ 1
    (Step.wake _ 1 0 (fun _ => none) genesis1 rfl rfl rfl rfl ⟨rfl, agrees _ _ _ _⟩
      (by
        show (∃ k, _) ∧ _
        exact ⟨⟨0, rfl⟩, fun _ h => by cases h⟩))
    rfl rfl (fun h => by cases h) rfl

theorem served6 : Serves H d0 (firstAppend c) (k6 (V := V)) (k7 c) :=
  Serves.append c.home c.writer 1 0 c.first.stored.digest (k6 (V := V)) 1 genesis1 5 c.first rfl rfl rfl
    (show 0 + 1 ≤ 7 by decide) rfl rfl

theorem step7 : Step H d0 (k7 c) (k8 c) :=
  Step.accept _ 1 1 1 1 ((k7 c).log 1 1) genesis1 rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_refl _) rfl

theorem step8 : Step H d0 (k8 c) (k9 c) :=
  Step.accept _ 2 1 1 1 ((k8 c).log 1 1) genesis1 rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_refl _) rfl

theorem step9 : Step H d0 (k9 c) (k10 c) :=
  Step.commit _ 1 1 votes genesis1 5 rfl rfl majority
    (by
      intro k _ voted
      rcases of_decide_eq_true voted with rfl | rfl <;> exact Nat.le_refl _)
    (Nat.le_refl _) (Nat.zero_le _)

theorem served10 : Serves H d0 (secondAppend c) (k10 c) (k11 c) :=
  Serves.append c.home c.writer 1 0 c.second.stored.digest (k10 c) 1 genesis1 5 c.second rfl rfl rfl
    (show 1 + 1 ≤ 7 by decide) rfl rfl

theorem step11 : Step H d0 (k11 c) (k12 c) :=
  Step.accept _ 1 1 1 2 ((k11 c).log 1 2) genesis1 rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_refl _) rfl

theorem step12 : Step H d0 (k12 c) (k13 c) :=
  Step.accept _ 2 1 1 2 ((k12 c).log 1 2) genesis1 rfl (by decide) rfl ⟨rfl, rfl⟩ rfl rfl
    (Nat.le_refl _) rfl

theorem step13 : Step H d0 (k13 c) (k14 c) :=
  Step.commit _ 1 2 votes genesis1 5 rfl rfl majority
    (by
      intro k _ voted
      rcases of_decide_eq_true voted with rfl | rfl <;> exact Nat.le_refl _)
    (Nat.le_succ _) (Nat.le_succ _)

theorem served14 : Serves H d0 (headRequest c) (k14 c) (k15 c) :=
  Serves.head c.home c.successor 0 0 0 _ 0 rfl

theorem step15 : Step H d0 (k15 c) (k16 c) :=
  Step.respond _ 0 1 1 genesis1 14 rfl rfl (by decide) ⟨rfl, rfl⟩

theorem step16 : Step H d0 (k16 c) (k17 c) :=
  Step.respond _ 0 2 1 genesis1 14 rfl rfl (by decide) ⟨rfl, rfl⟩

theorem step17 : Step H d0 (k17 c) (k18 c) :=
  Step.answerQuorum _ 0 14 1 5 genesis1 votes 2 rfl rfl rfl rfl majority
    (by
      intro k _ voted
      rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨_, rfl, rfl, rfl, rfl⟩)

theorem step18 : Step H d0 (k18 c) (k19 c) :=
  Step.createKey _ 2 1 none rfl (show 1 ∉ [0] by decide)

theorem step19 : Step H d0 (k19 c) (k20 c) :=
  Step.genesis _ 2 genesis2 ((k19 c).log 1) rfl (by decide)

theorem step20 : Step H d0 (k20 c) (k21 c) :=
  Step.fence _ 1 1 genesis1 rfl (by decide) ⟨rfl, rfl⟩

theorem step21 : Step H d0 (k21 c) (k22 c) :=
  Step.fence _ 2 1 genesis1 rfl (by decide) ⟨rfl, rfl⟩

/-- The fence certificate: keepers 1 and 2 are fenced, admitted at most 2, and keeper 1 holds 2. -/
theorem certified : Cert (k22 c) 1 votes 2 :=
  ⟨genesis1, rfl, majority,
    fun k _ voted => by
      rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨rfl, Nat.le_refl _⟩,
    1, by decide, rfl, Nat.le_refl _⟩

/-- The read round 0 answered by keepers 1 and 2 at 2 re-replicated segment 1 through 2. -/
theorem replicated : Replicated (k22 c) 1 2 :=
  ⟨genesis1, votes, 0, rfl, majority,
    fun k _ voted => by
      rcases of_decide_eq_true voted with rfl | rfl <;> exact ⟨_, rfl, rfl, Nat.le_refl _⟩⟩

theorem served22 : Serves H d0 (successorClaim c) (k22 c) (k23 c) :=
  Serves.claim c.home c.successor 2 Writer.Guard.none 1 _ _ 2
    (Step.sealTo _ 1 votes 2 (.hot 2) 0 rfl (certified c) (replicated c)
      (by
        show ∃ g', _
        exact ⟨genesis2, rfl, rfl, rfl, rfl, agrees _ _ _ _⟩)
      (by
        show (∃ k, _) ∧ _
        exact ⟨⟨1, rfl⟩, fun _ h => by cases h⟩))
    rfl rfl (fun h => by cases h) rfl

/-- The sealed checkpoint verifies at the seal's state. -/
theorem checkpoint_verified : (checkpoint c H d0).Verified H d0 (k23 c) := by
  show _ ∧ _
  exact ⟨rfl, ⟨_, rfl, rfl, rfl⟩, agrees _ _ _ _⟩

theorem checkpoint_verified24 : (checkpoint c H d0).Verified H d0 (k24 c) := by
  show _ ∧ _
  exact ⟨rfl, ⟨_, rfl, rfl, rfl⟩, agrees _ _ _ _⟩

theorem step23 : Step H d0 (k23 c) (k24 c) :=
  Step.trim _ 1 1 (checkpoint c H d0) 2 genesis1 rfl (by decide) ⟨rfl, rfl⟩ (checkpoint_verified c)
    (Nat.le_refl _) (Nat.le_refl _) (show 1 ≤ 3 by decide)

theorem step24 : Step H d0 (k24 c) (k25 c) :=
  Step.trim _ 2 1 (checkpoint c H d0) 2 genesis1 rfl (by decide) ⟨rfl, rfl⟩ (checkpoint_verified24 c)
    (Nat.le_refl _) (Nat.le_refl _) (show 1 ≤ 3 by decide)

/-- The answered head round's state is reachable. -/
theorem reach18 : Reachable H d0 (k18 c) :=
  .step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step
    (.step (.step (.step (.step (.step (.init _ _)
    step0) step1) step2) step3) step4) (served5 c).step) (served6 c).step) (step7 c)) (step8 c))
    (step9 c)) (served10 c).step) (step11 c)) (step12 c)) (step13 c)) (served14 c).step)
    (step15 c)) (step16 c)) (step17 c)

/-- The seal's state is reachable. -/
theorem reach23 : Reachable H d0 (k23 c) :=
  .step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step
    (.step (.step (.step (.step (.step (.step (.step (.step (.step (.step (.init _ _)
    step0) step1) step2) step3) step4) (served5 c).step) (served6 c).step) (step7 c)) (step8 c))
    (step9 c)) (served10 c).step) (step11 c)) (step12 c)) (step13 c)) (served14 c).step)
    (step15 c)) (step16 c)) (step17 c)) (step18 c)) (step19 c)) (step20 c)) (step21 c))
    (served22 c).step

/-- RTDB's floor release to 2 is covered by the sealed checkpoint. -/
theorem checkpoint_covers (inj : ChainInjective H) : CheckpointCovers H d0 (k23 c) 2 :=
  CheckpointCovers.of_verified inj (reach23 c) (checkpoint_verified c) (Nat.le_refl _)

end Steps

/-! ## The service trace -/

section Trace

variable (c : Scene V)

def sv0 : Svc V := { keeper := k0, floor := 0, heads := fun _ => none }
def sv1 : Svc V := { sv0 (V := V) with keeper := k1 }
def sv2 : Svc V := { sv1 (V := V) with keeper := k2 }
def sv3 : Svc V := { sv2 (V := V) with keeper := k3 }
def sv4 : Svc V := { sv3 (V := V) with keeper := k4 }
def sv5 : Svc V := { sv4 (V := V) with keeper := k5 }
def sv6 : Svc V := (sv5 (V := V)).serving (claimRequest c) k6
def sv7 : Svc V := (sv6 c).serving (firstAppend c) (k7 c)
def sv8 : Svc V := { sv7 c with keeper := k8 c }
def sv9 : Svc V := { sv8 c with keeper := k9 c }
def sv10 : Svc V := { sv9 c with keeper := k10 c }
def sv11 : Svc V := (sv10 c).serving (secondAppend c) (k11 c)
def sv12 : Svc V := { sv11 c with keeper := k12 c }
def sv13 : Svc V := { sv12 c with keeper := k13 c }
def sv14 : Svc V := { sv13 c with keeper := k14 c }
def sv15 : Svc V := (sv14 c).serving (headRequest c) (k15 c)
def sv16 : Svc V := { sv15 c with keeper := k16 c }
def sv17 : Svc V := { sv16 c with keeper := k17 c }
def sv18 : Svc V := { sv17 c with keeper := k18 c }
def sv19 : Svc V := { sv18 c with keeper := k19 c }
def sv20 : Svc V := { sv19 c with keeper := k20 c }
def sv21 : Svc V := { sv20 c with keeper := k21 c }
def sv22 : Svc V := { sv21 c with keeper := k22 c }
def sv23 : Svc V := (sv22 c).serving (successorClaim c) (k23 c)
def sv24 : Svc V := { sv23 c with floor := 2 }
def sv25 : Svc V := { sv24 c with keeper := k24 c }
def sv26 : Svc V := { sv25 c with keeper := k25 c }

/-- The service state at each log time. -/
def states : Nat → Svc V
  | 0 => sv0 | 1 => sv1 | 2 => sv2 | 3 => sv3 | 4 => sv4 | 5 => sv5
  | 6 => sv6 c | 7 => sv7 c | 8 => sv8 c | 9 => sv9 c | 10 => sv10 c | 11 => sv11 c
  | 12 => sv12 c | 13 => sv13 c | 14 => sv14 c | 15 => sv15 c | 16 => sv16 c | 17 => sv17 c
  | 18 => sv18 c | 19 => sv19 c | 20 => sv20 c | 21 => sv21 c | 22 => sv22 c | 23 => sv23 c
  | 24 => sv24 c | 25 => sv25 c | _ => sv26 c

/-- The log action at each log time. -/
def acts : Nat → Act
  | 5 => .serve (claimRequest c)
  | 6 => .serve (firstAppend c)
  | 10 => .serve (secondAppend c)
  | 14 => .serve (headRequest c)
  | 22 => .serve (successorClaim c)
  | 23 => .reclaim 2
  | n => if n < 26 then .keep else .idle

theorem initial (others : Keeper V → SessionId → Database.Observation → Prop) :
    (backend hash [] c.home others).machine.initial (states c 0) :=
  ⟨_, _, rfl, rfl, rfl⟩

private theorem quiet {s t : Keeper V} (wlen : t.wlen = s.wlen) (installed : t.installed = s.installed) :
    Quiet s t :=
  ⟨fun S _ => congrFun wlen S, installed⟩

/-- Every log time moves by the backend's transition relation. -/
theorem moves : ∀ n, Moves hash [] c.home (states c n) (acts c n) (states c (n + 1))
  | 0 => Moves.keep _ _ step0 (quiet rfl rfl)
  | 1 => Moves.keep _ _ step1 (quiet_genesis _ 1 genesis1 _ rfl)
  | 2 => Moves.keep _ _ step2 (quiet rfl rfl)
  | 3 => Moves.keep _ _ step3 (quiet rfl rfl)
  | 4 => Moves.keep _ _ step4 (quiet rfl rfl)
  | 5 => Moves.serve _ _ _ (served5 c) rfl
  | 6 => Moves.serve _ _ _ (served6 c) rfl
  | 7 => Moves.keep _ _ (step7 c) (quiet rfl rfl)
  | 8 => Moves.keep _ _ (step8 c) (quiet rfl rfl)
  | 9 => Moves.keep _ _ (step9 c) (quiet rfl rfl)
  | 10 => Moves.serve _ _ _ (served10 c) rfl
  | 11 => Moves.keep _ _ (step11 c) (quiet rfl rfl)
  | 12 => Moves.keep _ _ (step12 c) (quiet rfl rfl)
  | 13 => Moves.keep _ _ (step13 c) (quiet rfl rfl)
  | 14 => Moves.serve _ _ _ (served14 c) rfl
  | 15 => Moves.keep _ _ (step15 c) (quiet rfl rfl)
  | 16 => Moves.keep _ _ (step16 c) (quiet rfl rfl)
  | 17 => Moves.keep _ _ (step17 c) (quiet rfl rfl)
  | 18 => Moves.keep _ _ (step18 c) (quiet rfl rfl)
  | 19 => Moves.keep _ _ (step19 c) (quiet_genesis _ 2 genesis2 _ rfl)
  | 20 => Moves.keep _ _ (step20 c) (quiet rfl rfl)
  | 21 => Moves.keep _ _ (step21 c) (quiet rfl rfl)
  | 22 => Moves.serve _ _ _ (served22 c) rfl
  | 23 => Moves.reclaim _ 2 (Nat.zero_le _) (checkpoint_covers c inj)
  | 24 => Moves.keep _ _ (step23 c) (quiet rfl rfl)
  | 25 => Moves.keep _ _ (step24 c) (quiet rfl rfl)
  | n + 26 => by
    show Moves hash [] c.home (sv26 c) (if n + 26 < 26 then .keep else .idle) (sv26 c)
    rw [ite_eq_right (by omega)]
    exact Moves.idle _

/-! ## Facts the flagship reads off the trace -/

/-- The writer's claim reply: head `Hot 1`, cover = genesis base - 1 = 0. -/
theorem claim_held : ClaimHeld (k6 (V := V)) 0 := ⟨1, genesis1, rfl, rfl, rfl⟩

/-- The two transactions sit at positions 1 and 2 of segment 1. -/
theorem written_frames : (k11 c).log 1 1 = some c.first ∧ (k11 c).log 1 2 = some c.second :=
  ⟨rfl, rfl⟩

/-- Both transactions are committed by keepers 1 and 2 before the head round is invoked. -/
theorem committed_two : (k14 c).wcommit 1 = 2 := rfl

/-- The head round 0 was invoked for `headRequest` at time 14 and answered 2 at time 17. -/
theorem fresh_head : FreshHead (k18 c) 0 2 := ⟨14, 17, rfl, rfl⟩

/-- Round 0 answers the successor's head inquiry, from the round's invocation on. -/
theorem head_answers : HeadAnswers (sv18 c) c.successor 0 0 0 := ⟨c.home, 0, rfl⟩

/-- **The lost-ack inquiry, observed.** At time 18 the home database's journal observes the
successor's linearizable head reply to `headRequest` (applied 0, invocation 0): register version
`(k18 c).ver`, position 2, the answer of the fresh round 0 invoked for that inquiry. -/
theorem head_observed (others : Keeper V → SessionId → Database.Observation → Prop) :
    (journalFor hash [] c.home others (states c 18) c.home).observed c.successor
      (.head (k18 c).ver 2 0 true 0) := by
  rw [journalFor_home rfl]
  show ∃ round, HeadAnswers (sv18 c) c.successor 0 0 round ∧ HeadReply (k18 c) round (k18 c).ver 2 true
  exact ⟨0, head_answers c, rfl, Or.inr ⟨rfl, fresh_head c⟩⟩

/-- **The head reply covers both appends.** The answered position 2 is at or past every position
the writer acknowledged before round 0 was invoked (at keeper time 14; Logkeeper
`t2i_fresh_read_covers_acks`), and the writer acknowledged both appends, positions 1 and 2 of
segment 1 holding the first and the second frame, before that invocation. -/
theorem head_covers :
    (∀ segment p atTime, AckedAt (k18 c) segment p atTime → atTime < 14 → p ≤ 2) ∧
      (∃ t, AckedAt (k18 c) 1 1 t ∧ t < 14) ∧ (∃ t, AckedAt (k18 c) 1 2 t ∧ t < 14) ∧
      (k18 c).log 1 1 = some c.first ∧ (k18 c).log 1 2 = some c.second := by
  refine ⟨fun _ _ _ acked before =>
      t2i_fresh_read_covers_acks inj (reach18 (d0 := []) c) (rfl : (k18 c).ans 0 = some (2, 17))
        (rfl : (k18 c).inv 0 = some 14) acked before,
    ⟨_, ⟨_, List.Mem.tail _ (List.Mem.tail _ (List.Mem.head _)), rfl, rfl, rfl, rfl⟩, show 9 < 14 by decide⟩,
    ⟨_, ⟨_, List.Mem.tail _ (List.Mem.head _), rfl, rfl, rfl, rfl⟩, show 13 < 14 by decide⟩, rfl, rfl⟩

/-- The head reply gives the successor register version 1, the proposal of `successorClaim`. -/
theorem successor_learns_version : (k18 c).ver = 1 := rfl

/-- The writer replacement: segment 1 sealed at its recovered end 2 by keepers 1 and 2. -/
theorem sealed_one : (k23 c).sealed 1 = some ⟨2, votes, 22⟩ := rfl

/-- The successor's claim reply: head `Hot 2`, cover = genesis base - 1 = 2. -/
theorem successor_held : ClaimHeld (k23 c) 2 := ⟨2, genesis2, rfl, rfl, rfl⟩

/-- After the release, RTDB's floor is 2 and keepers 1 and 2 trimmed segment 1 through 2. -/
theorem released : (states c 26).floor = 2 ∧ (k25 c).trimBase 1 1 = 3 ∧ (k25 c).trimBase 2 1 = 3 :=
  ⟨rfl, rfl, rfl⟩

end Trace

end RTDB.System.Compose.LogkeeperWitness
