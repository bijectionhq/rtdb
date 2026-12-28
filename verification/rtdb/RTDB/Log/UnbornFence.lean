import Std
import RTDB.Log.Contract
import Logkeeper.Catalog

/-!
# An unborn fence and a birth never both succeed

One head key of a database, under the assumption that a conditional put is a linearizable compare-and-set and that a GET
returns the latest value.
Logkeeper writes heads there, and RTDB writes the tombstone of a database that is never born
(`rust/crates/log/src/unborn.rs`, `rust/crates/frame-evidence/src/unborn.rs`).
Logkeeper knows nothing of tombstones: RTDB's registers refuse every read of one, so no caller of Logkeeper takes it for a
head or learns its tag.

| Model | Rust |
| --- | --- |
| `Write.birth` | Logkeeper's `Heads::birth`, a put under `Condition::Absent` |
| `Write.retire` | `ScopedHeadRegisters::retire_unborn`, a put of `UnbornFenceReceipt::bytes` under `Condition::Absent` |
| `Write.replace` | every seal, park, end and annex write, under the tag of the head that it read |
| `stored`, `readHead` | `load_head`, and the refusal of a tombstone |
| `retireOutcome`, `settleRetire` | the reply of `retire_unborn` and its second read |
| `decodeSlot`, `decodeReceipt` | the head codec after `UnbornFenceReceipt::decode` |

The ghost fields `headTags`, `born` and `retired` record every tag issued to a head write, whether a birth landed, and which
receipt a retirement landed.
No birth installs or reports history over a retired slot, and no retirement lands over a born one.
A birth whose own checks fail refuses with its own refusal and writes nothing.
-/

namespace RTDB.Log.UnbornFence

/-- A head record; `nonce` identifies the birth or seal that wrote it and
`history` stands for the head value. -/
structure Record where
  version : Nat
  nonce : Nat
  history : Nat
deriving DecidableEq

/-- `rtdb_frame_evidence::unborn::UnbornFenceReceipt`. -/
structure Receipt where
  child : Nat
  feedKey : Nat
  reservation : Nat
  decision : Nat
deriving DecidableEq

/-- `rtdb_log::unborn::RetireUnborn`. -/
structure Order where
  child : Nat
  feedKey : Nat
  reservation : Nat
  decision : Nat

/-- `RetireUnborn::receipt`: only the create can install this fence. -/
def Order.receipt (o : Order) : Receipt := ⟨o.child, o.feedKey, o.reservation, o.decision⟩

/-- What the head key holds: a head of Logkeeper or a tombstone of RTDB. -/
inductive Slot
  | head (r : Record)
  | retired (x : Receipt)
deriving DecidableEq

/-- `Condition`: `If-None-Match: *` or `If-Match: <tag>`. There is no
unconditional put. -/
inductive Condition
  | absent
  | ifMatch (tag : Nat)

def holds : Condition → Option (Slot × Nat) → Bool
  | .absent, none => true
  | .ifMatch t, some (_, t') => decide (t = t')
  | _, _ => false

inductive Write
  | birth (r : Record)
  | retire (x : Receipt)
  | replace (tag : Nat) (r : Record)

def Write.condition : Write → Condition
  | .birth _ => .absent
  | .retire _ => .absent
  | .replace t _ => .ifMatch t

/-- One head key with its tag counter (every landed put has a fresh tag)
and the ghost history. -/
structure Key where
  slot : Option (Slot × Nat)
  counter : Nat
  headTags : List Nat
  born : Bool
  retired : Option Receipt

def init : Key := ⟨none, 0, [], false, none⟩

/-- A put whose condition held. -/
def land (k : Key) : Write → Key
  | .birth r => ⟨some (.head r, k.counter + 1), k.counter + 1, (k.counter + 1) :: k.headTags, true, k.retired⟩
  | .retire x => ⟨some (.retired x, k.counter + 1), k.counter + 1, k.headTags, k.born, some x⟩
  | .replace _ r => ⟨some (.head r, k.counter + 1), k.counter + 1, (k.counter + 1) :: k.headTags, k.born, k.retired⟩

/-- A conditional put that reaches the store. -/
def cas (k : Key) (w : Write) : Key := if holds w.condition k.slot then land k w else k

/-- Every other write of the key replaces the head it read under that head's tag,
and a read returns only head slots (`readHead`), so the tag is one
issued to a head write. -/
def Admissible (k : Key) : Write → Prop
  | .birth _ => True
  | .retire _ => True
  | .replace t _ => t ∈ k.headTags

/-- The register's history from `a` to `b`: a guarded run of `cas` over writes, each
admissible at the state it meets (`RTDB.Log.Contract.Replay.guarded`). Its invariants are
instances of the guarded run's invariant law, not inductions of their own. -/
def Star (a b : Key) : Prop :=
  ∃ ws : List Write, RTDB.Log.Contract.Replay.guarded Admissible cas a ws ∧ ws.foldl cas a = b

structure Inv (k : Key) : Prop where
  tags_issued : ∀ t ∈ k.headTags, t ≤ k.counter
  empty : k.slot = none → k.counter = 0 ∧ k.headTags = [] ∧ k.born = false ∧ k.retired = none
  head : ∀ r t, k.slot = some (.head r, t) → t ∈ k.headTags ∧ k.born = true ∧ k.retired = none
  retired : ∀ x t, k.slot = some (.retired x, t) → t ∉ k.headTags ∧ k.born = false ∧ k.retired = some x

theorem holds_absent {s : Option (Slot × Nat)} (h : holds .absent s = true) : s = none := by
  cases s with
  | none => rfl
  | some p =>
    obtain ⟨v, t⟩ := p
    simp [holds] at h

theorem holds_match {t : Nat} {s : Option (Slot × Nat)} (h : holds (.ifMatch t) s = true) :
    ∃ v, s = some (v, t) := by
  cases s with
  | none => simp [holds] at h
  | some p =>
    obtain ⟨v, u⟩ := p
    have e : t = u := by simpa [holds] using h
    exact ⟨v, by rw [e]⟩

theorem inv_init : Inv init := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro t ht
    simp [init] at ht
  · intro _
    exact ⟨rfl, rfl, rfl, rfl⟩
  · intro r t h
    simp [init] at h
  · intro x t h
    simp [init] at h

theorem inv_land_birth {k : Key} {r : Record} (inv : Inv k) (empty : k.slot = none) :
    Inv (land k (.birth r)) := by
  obtain ⟨_, tags0, _, ret0⟩ := inv.empty empty
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro t ht
    have ht' : t ∈ (k.counter + 1) :: k.headTags := ht
    rw [tags0] at ht'
    have e : t = k.counter + 1 := by simpa using ht'
    show t ≤ k.counter + 1
    omega
  · intro h
    have h' : some (Slot.head r, k.counter + 1) = none := h
    cases h'
  · intro r' t h
    have h' : some (Slot.head r, k.counter + 1) = some (Slot.head r', t) := h
    have e : k.counter + 1 = t := congrArg Prod.snd (Option.some.inj h')
    refine ⟨?_, rfl, ret0⟩
    show t ∈ (k.counter + 1) :: k.headTags
    rw [← e]
    simp
  · intro x t h
    have h' : some (Slot.head r, k.counter + 1) = some (Slot.retired x, t) := h
    cases h'

theorem inv_land_retire {k : Key} {x : Receipt} (inv : Inv k) (empty : k.slot = none) :
    Inv (land k (.retire x)) := by
  obtain ⟨_, tags0, born0, _⟩ := inv.empty empty
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro t ht
    have ht' : t ∈ k.headTags := ht
    rw [tags0] at ht'
    simp at ht'
  · intro h
    have h' : some (Slot.retired x, k.counter + 1) = none := h
    cases h'
  · intro r t h
    have h' : some (Slot.retired x, k.counter + 1) = some (Slot.head r, t) := h
    cases h'
  · intro x' t h
    have h' : some (Slot.retired x, k.counter + 1) = some (Slot.retired x', t) := h
    have e : Slot.retired x = Slot.retired x' := congrArg Prod.fst (Option.some.inj h')
    have ex : x = x' := Slot.retired.inj e
    refine ⟨?_, born0, ?_⟩
    · show t ∉ k.headTags
      rw [tags0]
      simp
    · show some x = some x'
      rw [ex]

theorem inv_land_replace {k : Key} {u : Nat} {r : Record} (inv : Inv k)
    (ok : Admissible k (.replace u r)) (h : holds (Write.replace u r).condition k.slot = true) :
    Inv (land k (.replace u r)) := by
  have mem : u ∈ k.headTags := ok
  obtain ⟨v, hv⟩ := holds_match h
  cases v with
  | retired x => exact absurd mem (inv.retired x u hv).1
  | head r0 =>
    obtain ⟨_, born0, ret0⟩ := inv.head r0 u hv
    refine ⟨?_, ?_, ?_, ?_⟩
    · intro t ht
      have ht' : t ∈ (k.counter + 1) :: k.headTags := ht
      show t ≤ k.counter + 1
      rcases List.mem_cons.mp ht' with e | m
      · omega
      · have le := inv.tags_issued t m
        omega
    · intro h'
      have h'' : some (Slot.head r, k.counter + 1) = none := h'
      cases h''
    · intro r' t h'
      have h'' : some (Slot.head r, k.counter + 1) = some (Slot.head r', t) := h'
      have e : k.counter + 1 = t := congrArg Prod.snd (Option.some.inj h'')
      refine ⟨?_, born0, ret0⟩
      show t ∈ (k.counter + 1) :: k.headTags
      rw [← e]
      simp
    · intro x t h'
      have h'' : some (Slot.head r, k.counter + 1) = some (Slot.retired x, t) := h'
      cases h''

theorem inv_cas {k : Key} {w : Write} (inv : Inv k) (ok : Admissible k w) : Inv (cas k w) := by
  unfold cas
  split
  · rename_i h
    cases w with
    | birth r => exact inv_land_birth inv (holds_absent h)
    | retire x => exact inv_land_retire inv (holds_absent h)
    | replace u r => exact inv_land_replace inv ok h
  · exact inv

theorem star_inv {a b : Key} (path : Star a b) : Inv a → Inv b := by
  intro inv
  obtain ⟨ws, guard, rfl⟩ := path
  exact RTDB.Log.Contract.Replay.guarded_invariant Admissible cas Inv (fun _ _ h ok => inv_cas h ok)
    ws a inv guard

/-- `retire_unborn` and `birth` both create with `Condition::Absent`: at most
one of them ever lands on a key. -/
theorem at_most_one {k : Key} (inv : Inv k) : ¬ (k.born = true ∧ k.retired.isSome = true) := by
  intro both
  obtain ⟨born, ret⟩ := both
  cases hs : k.slot with
  | none =>
    rw [(inv.empty hs).2.2.1] at born
    simp at born
  | some p =>
    obtain ⟨v, t⟩ := p
    cases v with
    | head r =>
      rw [(inv.head r t hs).2.2] at ret
      simp at ret
    | retired x =>
      rw [(inv.retired x t hs).2.1] at born
      simp at born

theorem reachable_at_most_one {k : Key} (path : Star init k) :
    ¬ (k.born = true ∧ k.retired.isSome = true) :=
  at_most_one (star_inv path inv_init)

/-- No product write changes a retired slot. -/
theorem retired_step {k : Key} {w : Write} {x : Receipt} {t : Nat} (inv : Inv k)
    (slot : k.slot = some (.retired x, t)) (ok : Admissible k w) : cas k w = k := by
    have refused : ¬ holds w.condition k.slot = true := by
      intro h
      cases w with
      | birth r =>
        have e := holds_absent h
        rw [slot] at e
        cases e
      | retire y =>
        have e := holds_absent h
        rw [slot] at e
        cases e
      | replace u r =>
        have mem : u ∈ k.headTags := ok
        obtain ⟨v, hv⟩ := holds_match h
        rw [slot] at hv
        have e : t = u := congrArg Prod.snd (Option.some.inj hv)
        rw [← e] at mem
        exact (inv.retired x t slot).1 mem
    unfold cas
    rw [ite_eq_right refused]

/-- A retired slot is a fixed point of every admitted write, so every history leaves it
(`Contract.Replay.guarded_invariant` with the invariant "the key is `a`"). -/
theorem retired_forever {a b : Key} {x : Receipt} {t : Nat} (path : Star a b) :
    Inv a → a.slot = some (.retired x, t) → b = a := by
  intro inv slot
  obtain ⟨ws, guard, rfl⟩ := path
  exact RTDB.Log.Contract.Replay.guarded_invariant Admissible cas (· = a)
    (fun s _ hs ok => by
      have e : s = a := hs
      subst e
      exact retired_step inv slot ok) ws a rfl guard

/-! ## Reads -/

inductive Read
  | absent
  | head (r : Record)
  | retired (x : Receipt)
  | busy
  | failed
deriving DecidableEq

/-- `load_head` on an answering register. -/
def stored (k : Key) : Read :=
  match k.slot with
  | none => .absent
  | some (.head r, _) => .head r
  | some (.retired x, _) => .retired x

/-- A register GET at `k`: the slot, a throttle or a failure. -/
def ReadAt (k : Key) (rd : Read) : Prop := rd = stored k ∨ rd = .busy ∨ rd = .failed

/-- A GET taken at any state the register reaches from `k`. -/
def ReadAfter (k : Key) (rd : Read) : Prop := ∃ k', Star k k' ∧ ReadAt k' rd

theorem stored_spec (k : Key) :
    (k.slot = none ∧ stored k = .absent) ∨
      (∃ r t, k.slot = some (.head r, t) ∧ stored k = .head r) ∨
      (∃ x t, k.slot = some (.retired x, t) ∧ stored k = .retired x) := by
  cases hs : k.slot with
  | none => exact Or.inl ⟨rfl, by simp [stored, hs]⟩
  | some p =>
    obtain ⟨v, t⟩ := p
    cases v with
    | head r => exact Or.inr (Or.inl ⟨r, t, rfl, by simp [stored, hs]⟩)
    | retired x => exact Or.inr (Or.inr ⟨x, t, rfl, by simp [stored, hs]⟩)

theorem read_of_retired {k : Key} {x : Receipt} {t : Nat} {rd : Read} (inv : Inv k)
    (slot : k.slot = some (.retired x, t)) (later : ReadAfter k rd) :
    rd = .retired x ∨ rd = .busy ∨ rd = .failed := by
  unfold ReadAfter at later
  obtain ⟨k', path, seen⟩ := later
  have e : k' = k := retired_forever path inv slot
  subst e
  unfold ReadAt at seen
  rcases seen with h | h | h
  · refine Or.inl ?_
    rw [h]
    simp [stored, slot]
  · exact Or.inr (Or.inl h)
  · exact Or.inr (Or.inr h)

/-- A head read of Logkeeper through RTDB's registers. A tombstone is the unborn refusal and never a head.
The refusal carries no receipt; the model keeps the one that the slot holds, which `unborn_receipt` reads. -/
inductive HeadRead
  | found (r : Record)
  | absent
  | retiredUnborn (x : Receipt)
  | busy
  | registerError
deriving DecidableEq

def readHead : Read → HeadRead
  | .absent => .absent
  | .head r => .found r
  | .retired x => .retiredUnborn x
  | .busy => .busy
  | .failed => .registerError

/-- Every read and every replacement of a head starts with a read of the slot, and over a tombstone it refuses:
none of them reports history or reaches a CAS. -/
theorem read_head_over_retired {k : Key} {x : Receipt} {t : Nat} {rd : Read} (inv : Inv k)
    (slot : k.slot = some (.retired x, t)) (later : ReadAfter k rd) :
    readHead rd = .retiredUnborn x ∨ readHead rd = .busy ∨ readHead rd = .registerError := by
  rcases read_of_retired inv slot later with h | h | h <;> subst h <;> simp [readHead]

theorem reads_report_no_history {k : Key} {x : Receipt} {t : Nat} {rd : Read} (inv : Inv k)
    (slot : k.slot = some (.retired x, t)) (later : ReadAfter k rd) (r : Record) :
    readHead rd ≠ .found r ∧ readHead rd ≠ .absent := by
  rcases read_head_over_retired inv slot later with h | h | h <;> rw [h] <;>
    exact ⟨by simp, by simp⟩

/-- A tag that a read returns with a record is a head tag, which makes `Write.replace` admissible. -/
theorem found_tag_is_head_tag {k : Key} {r : Record} {t : Nat} (inv : Inv k)
    (slot : k.slot = some (.head r, t)) : readHead (stored k) = .found r ∧ t ∈ k.headTags := by
  refine ⟨by simp [readHead, stored, slot], (inv.head r t slot).1⟩

/-! ## The register's replies -/

inductive Reply
  | ok
  | lost
  | ambiguous
  | busy
  | failed
deriving DecidableEq

/-- What the register may answer for a put of `w` at `k`, and whether it
landed. `Ambiguous` may hide a landed or a dropped write. -/
inductive Answer (k : Key) (w : Write) : Bool → Reply → Prop
  | landed (h : holds w.condition k.slot = true) (r : Reply) (hr : r = .ok ∨ r = .ambiguous) :
      Answer k w true r
  | refused (h : holds w.condition k.slot = false) (r : Reply) (hr : r = .lost ∨ r = .ambiguous) :
      Answer k w false r
  | dropped (r : Reply) (hr : r = .busy ∨ r = .failed ∨ r = .ambiguous) : Answer k w false r

/-! ## Birth -/

inductive Amb
  | current (r : Record)
  | retired (x : Receipt)
  | unknown

/-- Logkeeper's read after an ambiguous put: up to four reads, retrying `Busy`. -/
def readAmbiguous : Nat → List Read → Amb
  | 0, _ => .unknown
  | _ + 1, [] => .unknown
  | n + 1, rd :: rest =>
    match rd with
    | .head c => .current c
    | .retired x => .retired x
    | .busy => readAmbiguous n rest
    | .absent => .unknown
    | .failed => .unknown

inductive BirthOut
  | installed (r : Record)
  | alreadyExists
  | retiredUnborn (x : Receipt)
  | busy
  | registerError
  | unknown
  | malformed
deriving DecidableEq

/-- A birth that lost the slot reads it, and answers `Exists` over a head. -/
def birthAfterLoss : Read → BirthOut
  | .absent => .alreadyExists
  | .head _ => .alreadyExists
  | .retired x => .retiredUnborn x
  | .busy => .busy
  | .failed => .registerError

/-- Logkeeper's birth after its own checks: one create-only put. -/
def birthOutcome (sent : Record) (reply : Reply) (reads : List Read) (lossRead : Read) : BirthOut :=
  match reply with
  | .ok => .installed sent
  | .lost => birthAfterLoss lossRead
  | .ambiguous =>
    match readAmbiguous 4 reads with
    | .current c =>
      if c.nonce = sent.nonce then .installed sent
      else if sent.version ≤ c.version then birthAfterLoss lossRead
      else .unknown
    | .retired x => .retiredUnborn x
    | .unknown => .unknown
  | .busy => .busy
  | .failed => .registerError

/-- The checks of a birth run before any register access. A failure refuses with its own refusal and writes nothing. -/
def birthRun (preflight : Bool) (sent : Record) (reply : Reply) (reads : List Read)
    (lossRead : Read) : BirthOut :=
  if preflight then birthOutcome sent reply reads lossRead else .malformed

/-- The birth outcomes that neither install nor report history over `x`. -/
def Fenced (x : Receipt) : BirthOut → Prop
  | .retiredUnborn y => y = x
  | .busy => True
  | .registerError => True
  | .unknown => True
  | .malformed => True
  | .installed _ => False
  | .alreadyExists => False

theorem ambiguous_over_retired {x : Receipt} (n : Nat) (reads : List Read)
    (each : ∀ rd ∈ reads, rd = .retired x ∨ rd = .busy ∨ rd = .failed) :
    readAmbiguous n reads = .retired x ∨ readAmbiguous n reads = .unknown := by
  induction n generalizing reads with
  | zero => exact Or.inr (by simp [readAmbiguous])
  | succ n ih =>
    cases reads with
    | nil => exact Or.inr (by simp [readAmbiguous])
    | cons rd rest =>
      rcases each rd (by simp) with h | h | h
      · subst h
        exact Or.inl (by simp [readAmbiguous])
      · subst h
        have tail := ih rest (fun r m => each r (by simp [m]))
        simpa [readAmbiguous] using tail
      · subst h
        exact Or.inr (by simp [readAmbiguous])

/-- A birth over a retired slot never lands, never reports `Ok` and ends
fenced: `RetiredUnborn` of that receipt, or a register fault. -/
theorem birth_over_retired {k : Key} {x : Receipt} {t : Nat} {sent : Record} {applied : Bool}
    {reply : Reply} {reads : List Read} {lossRead : Read}
    (inv : Inv k) (slot : k.slot = some (.retired x, t))
    (answer : Answer k (.birth sent) applied reply)
    (ambiguousReads : ∀ rd ∈ reads, ReadAfter k rd) (loss : ReadAfter k lossRead) :
    applied = false ∧ reply ≠ .ok ∧ Fenced x (birthOutcome sent reply reads lossRead) := by
  have refused : holds (Write.birth sent).condition k.slot = false := by
    show holds .absent k.slot = false
    simp [holds, slot]
  have lossFenced : Fenced x (birthAfterLoss lossRead) := by
    rcases read_of_retired inv slot loss with h | h | h <;> subst h <;> simp [Fenced, birthAfterLoss]
  have ambFenced : readAmbiguous 4 reads = .retired x ∨ readAmbiguous 4 reads = .unknown :=
    ambiguous_over_retired 4 reads (fun rd m => read_of_retired inv slot (ambiguousReads rd m))
  cases answer with
  | landed h _ _ =>
    rw [refused] at h
    cases h
  | refused _ r hr =>
    refine ⟨rfl, ?_, ?_⟩
    · rcases hr with e | e <;> subst e <;> simp
    · rcases hr with e | e <;> subst e
      · exact lossFenced
      · rcases ambFenced with h | h <;> simp [birthOutcome, h, Fenced]
  | dropped r hr =>
    refine ⟨rfl, ?_, ?_⟩
    · rcases hr with e | e | e <;> subst e <;> simp
    · rcases hr with e | e | e <;> subst e
      · simp [birthOutcome, Fenced]
      · simp [birthOutcome, Fenced]
      · rcases ambFenced with h | h <;> simp [birthOutcome, h, Fenced]

/-- With preflight: a malformed birth refuses on its own, a well-formed one
as above. -/
theorem birth_run_over_retired {k : Key} {x : Receipt} {t : Nat} {sent : Record} {applied : Bool}
    {reply : Reply} {reads : List Read} {lossRead : Read}
    (inv : Inv k) (slot : k.slot = some (.retired x, t))
    (answer : Answer k (.birth sent) applied reply)
    (ambiguousReads : ∀ rd ∈ reads, ReadAfter k rd) (loss : ReadAfter k lossRead)
    (preflight : Bool) : Fenced x (birthRun preflight sent reply reads lossRead) := by
  cases preflight with
  | false => simp [birthRun, Fenced]
  | true => exact (birth_over_retired inv slot answer ambiguousReads loss).2.2

/-- A birth that passes preflight and whose register exchange answers (the
put replies and the re-read returns the slot) refuses with `RetiredUnborn`. -/
theorem birth_answered_is_retired_unborn {k : Key} {x : Receipt} {t : Nat} {sent : Record}
    {reads : List Read} {lossRead : Read} {reply : Reply} (inv : Inv k)
    (slot : k.slot = some (.retired x, t))
    (ambiguousReads : ∀ rd ∈ reads, ReadAfter k rd) (loss : ReadAfter k lossRead)
    (answered : (reply = .lost ∧ lossRead ≠ .busy ∧ lossRead ≠ .failed) ∨
      (reply = .ambiguous ∧ readAmbiguous 4 reads ≠ .unknown)) :
    birthOutcome sent reply reads lossRead = .retiredUnborn x := by
  rcases answered with ⟨e, nb, nf⟩ | ⟨e, na⟩
  · subst e
    rcases read_of_retired inv slot loss with h | h | h
    · subst h
      rfl
    · exact absurd h nb
    · exact absurd h nf
  · subst e
    rcases ambiguous_over_retired 4 reads
        (fun rd m => read_of_retired inv slot (ambiguousReads rd m)) with h | h
    · simp [birthOutcome, h]
    · exact absurd h na

/-! ## Retirement -/

inductive RetireOut
  | retired (x : Receipt)
  | occupied (r : Record)
  | conflict
  | unknown
  | busy
  | registerError
deriving DecidableEq

/-- `retire_unborn` after a lost or ambiguous put: the slot decides. -/
def settleRetire (receipt : Receipt) : Read → RetireOut
  | .head r => .occupied r
  | .retired p => if p = receipt then .retired p else .conflict
  | .absent => .unknown
  | .busy => .unknown
  | .failed => .unknown

def retireOutcome (receipt : Receipt) (reply : Reply) (reread : Read) : RetireOut :=
  match reply with
  | .ok => .retired receipt
  | .lost => settleRetire receipt reread
  | .ambiguous => settleRetire receipt reread
  | .busy => .busy
  | .failed => .registerError

theorem settle_reports_only_its_receipt {receipt y : Receipt} {rd : Read}
    (out : settleRetire receipt rd = .retired y) : y = receipt := by
  cases rd with
  | retired p =>
    by_cases same : p = receipt
    · have e : settleRetire receipt (.retired p) = .retired p := ite_eq_left same
      rw [e] at out
      cases out
      exact same
    · have e : settleRetire receipt (.retired p) = .conflict := ite_eq_right same
      rw [e] at out
      cases out
  | _ => simp [settleRetire] at out

/-- The unsigned receipt a retire reports is exactly the receipt it put:
RTDB's register can only hold the CAS value or its identical re-read. -/
theorem retire_reports_only_its_receipt {receipt y : Receipt} {reply : Reply} {rd : Read}
    (out : retireOutcome receipt reply rd = .retired y) : y = receipt := by
  cases reply with
  | ok =>
    have e : retireOutcome receipt .ok rd = .retired receipt := rfl
    rw [e] at out
    cases out
    rfl
  | lost => exact settle_reports_only_its_receipt out
  | ambiguous => exact settle_reports_only_its_receipt out
  | busy => simp [retireOutcome] at out
  | failed => simp [retireOutcome] at out

/-- An ambiguous retire resolves only to the identical receipt, an occupying
head, a conflict, or unknown. -/
theorem ambiguous_retire_resolves (receipt : Receipt) (rd : Read) :
    retireOutcome receipt .ambiguous rd = .retired receipt ∨
      (∃ r, retireOutcome receipt .ambiguous rd = .occupied r) ∨
      retireOutcome receipt .ambiguous rd = .conflict ∨
      retireOutcome receipt .ambiguous rd = .unknown := by
  cases rd with
  | head r => exact Or.inr (Or.inl ⟨r, rfl⟩)
  | retired p =>
    by_cases px : p = receipt
    · subst px
      exact Or.inl (ite_eq_left rfl)
    · exact Or.inr (Or.inr (Or.inl (ite_eq_right px)))
  | absent => exact Or.inr (Or.inr (Or.inr rfl))
  | busy => exact Or.inr (Or.inr (Or.inr rfl))
  | failed => exact Or.inr (Or.inr (Or.inr rfl))

/-- `Ok` means the receipt landed. -/
theorem retire_ok_installs {k : Key} {receipt : Receipt} {applied : Bool}
    (answer : Answer k (.retire receipt) applied .ok) :
    applied = true ∧ (cas k (.retire receipt)).slot = some (.retired receipt, k.counter + 1) ∧
      (cas k (.retire receipt)).retired = some receipt := by
  cases answer with
  | landed h _ _ =>
    have e : cas k (.retire receipt) = land k (.retire receipt) := ite_eq_left h
    rw [e]
    exact ⟨rfl, rfl, rfl⟩
  | refused _ _ hr => rcases hr with h | h <;> cases h
  | dropped _ hr => rcases hr with h | h | h <;> cases h

/-- A settled receipt is the one stored at the re-read. -/
theorem settle_retired_is_stored {k : Key} {receipt y : Receipt} {rd : Read} (seen : ReadAt k rd)
    (out : settleRetire receipt rd = .retired y) :
    y = receipt ∧ ∃ t, k.slot = some (.retired receipt, t) := by
  refine ⟨settle_reports_only_its_receipt out, ?_⟩
  unfold ReadAt at seen
  rcases seen with h | h | h
  · rcases stored_spec k with ⟨_, e⟩ | ⟨r, t, _, e⟩ | ⟨x, t, hs, e⟩
    · rw [h, e] at out
      simp [settleRetire] at out
    · rw [h, e] at out
      simp [settleRetire] at out
    · rw [h, e] at out
      by_cases px : x = receipt
      · exact ⟨t, by rw [hs, px]⟩
      · have c : settleRetire receipt (.retired x) = .conflict := ite_eq_right px
        rw [c] at out
        cases out
  · rw [h] at out
    simp [settleRetire] at out
  · rw [h] at out
    simp [settleRetire] at out

/-- A conflict (`FORK_DISPOSITION`) means that a different receipt holds the slot. -/
theorem settle_conflict_is_other {k : Key} {receipt : Receipt} {rd : Read} (seen : ReadAt k rd)
    (out : settleRetire receipt rd = .conflict) :
    ∃ p t, p ≠ receipt ∧ k.slot = some (.retired p, t) := by
  unfold ReadAt at seen
  rcases seen with h | h | h
  · rcases stored_spec k with ⟨_, e⟩ | ⟨r, t, _, e⟩ | ⟨x, t, hs, e⟩
    · rw [h, e] at out
      simp [settleRetire] at out
    · rw [h, e] at out
      simp [settleRetire] at out
    · rw [h, e] at out
      by_cases px : x = receipt
      · have c : settleRetire receipt (.retired x) = .retired x := ite_eq_left px
        rw [c] at out
        cases out
      · exact ⟨x, t, px, hs⟩
  · rw [h] at out
    simp [settleRetire] at out
  · rw [h] at out
    simp [settleRetire] at out

/-- `Occupied` means a born head holds the slot and no fence ever landed. -/
theorem settle_occupied_is_head {k : Key} {receipt : Receipt} {rd : Read} {r : Record}
    (inv : Inv k) (seen : ReadAt k rd) (out : settleRetire receipt rd = .occupied r) :
    (∃ t, k.slot = some (.head r, t)) ∧ k.born = true ∧ k.retired = none := by
  unfold ReadAt at seen
  rcases seen with h | h | h
  · rcases stored_spec k with ⟨_, e⟩ | ⟨r0, t, hs, e⟩ | ⟨x, t, _, e⟩
    · rw [h, e] at out
      simp [settleRetire] at out
    · rw [h, e] at out
      have out' : RetireOut.occupied r0 = .occupied r := out
      have same : r0 = r := RetireOut.occupied.inj out'
      rw [same] at hs
      exact ⟨⟨t, hs⟩, (inv.head r t hs).2⟩
    · rw [h, e] at out
      by_cases px : x = receipt
      · have c : settleRetire receipt (.retired x) = .retired x := ite_eq_left px
        rw [c] at out
        cases out
      · have c : settleRetire receipt (.retired x) = .conflict := ite_eq_right px
        rw [c] at out
        cases out
  · rw [h] at out
    simp [settleRetire] at out
  · rw [h] at out
    simp [settleRetire] at out

/-! ## Decoding

The tags `logkeeper/head/v25\0` and `rtdb/unborn-head/v1\0` differ
at offset 0, so neither is a prefix of the other. The model represents
the different tags and each field with one element. -/

def headTag : List Nat := [0]
def retiredTag : List Nat := [1]

def encodeReceipt (x : Receipt) : List Nat :=
  retiredTag ++ [x.child, x.feedKey, x.reservation, x.decision]

def encodeHead (r : Record) : List Nat := headTag ++ [r.version, r.nonce, r.history]

/-- `UnbornFenceReceipt::decode`: the tag, the four fields, no
trailing bytes. -/
def decodeReceipt (b : List Nat) : Option Receipt :=
  match b with
  | [t, c, f, r, d] => if t = 1 then some ⟨c, f, r, d⟩ else none
  | _ => none

def decodeHead (b : List Nat) : Option Record :=
  match b with
  | [t, v, n, h] => if t = 0 then some ⟨v, n, h⟩ else none
  | _ => none

/-- The receipt decodes first, and bytes with its tag decode only as a receipt. -/
def decodeSlot (b : List Nat) : Option Slot :=
  if retiredTag.isPrefixOf b then (decodeReceipt b).map .retired else (decodeHead b).map .head

theorem decode_encode_receipt (x : Receipt) :
    decodeSlot (encodeReceipt x) = some (.retired x) := by
  obtain ⟨c, f, r, d⟩ := x
  first
    | rfl
    | simp [decodeSlot, decodeReceipt, encodeReceipt, retiredTag]

theorem order_receipt_decodes (o : Order) :
    decodeSlot (encodeReceipt o.receipt) = some (.retired o.receipt) :=
  decode_encode_receipt o.receipt

theorem decode_encode_head (r : Record) : decodeSlot (encodeHead r) = some (.head r) := by
  obtain ⟨v, n, h⟩ := r
  first
    | rfl
    | simp [decodeSlot, decodeHead, encodeHead, headTag, retiredTag]

/-- The first install follows from the actual successful absent CAS.
The counter here counts installs, not the opaque physical ETag. -/
theorem retire_first {k : Key} (inv : Inv k) (x : Receipt)
    (wins : holds (Write.retire x).condition k.slot = true) :
    cas k (.retire x) = cas init (.retire x) := by
  obtain ⟨counter, tags, born, _⟩ := inv.empty (holds_absent wins)
  rw [cas, ite_eq_left wins]
  simp [land, counter, tags, born, cas, init, Write.condition, holds]

instance (k : Key) (w : Write) : Decidable (Admissible k w) := by
  cases w <;> unfold Admissible <;> infer_instance

/-- An answering register resolves a delayed order. A failed read is
separately unknown for every order, so cannot serve as this probe. -/
def retryProbe (k : Key) (order : Receipt) : Option RetireOut :=
  some (settleRetire order (stored k))

/-- All four fields suffice for every admitted continuation and each
difference is visible to an exact retry, even before the next write. -/
theorem terminal_future_iff (x y : Receipt) :
    let view := _root_.Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Admissible cas) retryProbe
    view (some (cas init (.retire x))) = view (some (cas init (.retire y))) ↔ x = y := by
  constructor
  · intro same
    have answer := ((_root_.Logkeeper.Catalog.Factors.step_iff Admissible cas retryProbe
      (cas init (.retire x)) (cas init (.retire y))).mp same).1 x
    apply Classical.byContradiction
    intro diff
    simp [retryProbe, stored, cas, init, Write.condition, holds, land, settleRetire, Ne.symm diff] at answer
  · rintro rfl
    rfl

theorem decoded_order_future (o : Order) (k : Key) (inv : Inv k)
    (wins : holds (Write.retire o.receipt).condition k.slot = true) :
    ∃ x, decodeSlot (encodeReceipt o.receipt) = some (.retired x) ∧
      _root_.Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Admissible cas) retryProbe
        (some (cas k (.retire o.receipt))) =
      _root_.Logkeeper.Catalog.Factors.future (RTDB.Log.Contract.Replay.guardStep Admissible cas) retryProbe
        (some (cas init (.retire x))) := by
  refine ⟨o.receipt, order_receipt_decodes o, ?_⟩
  rw [retire_first inv o.receipt wins]

/-- Retired-tagged bytes never report history. -/
theorem retired_tag_never_reports_history {b : List Nat} (tagged : retiredTag.isPrefixOf b = true)
    (r : Record) : decodeSlot b ≠ some (.head r) := by
  unfold decodeSlot
  rw [ite_eq_left tagged]
  cases decodeReceipt b <;> simp

/-! ## Mutation controls -/

section Controls

def rec0 : Record := ⟨1, 7, 0⟩
def fence0 : Receipt := ⟨5, 5, 2, 3⟩
def fence1 : Receipt := ⟨5, 5, 2, 4⟩

/-- Control 1: write the retired slot unconditionally (`Condition::Any`).
It lands over a born head: born and retired both hold, against
`at_most_one`. -/
def retireAny (k : Key) (x : Receipt) : Key := land k (.retire x)

def bornKey : Key := cas init (.birth rec0)

theorem control_retire_any :
    bornKey.slot = some (.head rec0, 1) ∧ (retireAny bornKey fence0).slot = some (.retired fence0, 2) ∧
      (retireAny bornKey fence0).born = true ∧ (retireAny bornKey fence0).retired.isSome = true := by
  decide

/-- Control 2: a birth that finds a retired slot overwrites it. The slot
leaves `RetiredUnborn` (against `retired_forever`), born and retired both
hold, and `read_head` then reports history. -/
def birthOverwrites (k : Key) (r : Record) : Key :=
  match k.slot with
  | some (.retired _, _) => land k (.birth r)
  | _ => cas k (.birth r)

def fencedKey : Key := cas init (.retire fence0)

/-- Reopening the namespace empty admits a delayed birth. Reusing the
first head tag then admits the old writer's conditional replacement. -/
theorem control_reinstall :
    (cas fencedKey (.birth rec0)).slot = some (.retired fence0, 1) ∧
    (cas init (.birth rec0)).slot = some (.head rec0, 1) ∧
    (cas (cas init (.birth ⟨1, 8, 0⟩)) (.replace 1 ⟨2, 7, 9⟩)).slot =
      some (.head ⟨2, 7, 9⟩, 2) := by
  decide

theorem control_birth_overwrites :
    fencedKey.slot = some (.retired fence0, 1) ∧
      (birthOverwrites fencedKey rec0).slot = some (.head rec0, 2) ∧
      (birthOverwrites fencedKey rec0).born = true ∧
      (birthOverwrites fencedKey rec0).retired = some fence0 ∧
      readHead (stored (birthOverwrites fencedKey rec0)) = .found rec0 := by
  decide

/-- Control 3: settle a lost or ambiguous retire as `RetiredUnborn` whatever
receipt the re-read finds. It reports another order's receipt, against
`retire_reports_only_its_receipt`. -/
def settleRetireLax (receipt : Receipt) : Read → RetireOut
  | .retired p => .retired p
  | rd => settleRetire receipt rd

theorem control_settle_other_receipt :
    settleRetireLax fence0 (.retired fence1) = .retired fence1 ∧ fence1 ≠ fence0 ∧
      settleRetire fence0 (.retired fence1) = .conflict := by
  decide

end Controls

end RTDB.Log.UnbornFence
