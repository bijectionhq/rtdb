import RTDB.System.Multi.RegisterObservation
import RTDB.Log.Contract
import Logkeeper.Seat

set_option autoImplicit false

/-!
Register winner and output binding for one database root register.

The durable write (lane 33) supplies only `store ref = some obj`, e.g. by
`Published.synced_value` at a completed barrier. The CAS is modelled once,
by `NativePublication.cas`; `Admitted` names that single equation and every
consequence is derived from it. The published output is never taken from a
reply: it is the observed slot winner, resolved through the object that
carries that catalog (`RegisterObservation.carried`, the Lean image of
`PublishedCheckpoint::published_cut` in
fold-persisted/src/durable_roots/publication/published.rs).

The register is an instance of the seat (`Logkeeper.Seat`): `register` gives
its one conditional write, and `fence` says that its epoch only rises. The run
of attempts, exclusion, delayed attempts and stale epochs are laws of the seat.

Results:
* `Admitted.fields`, `admit`: the applied CAS fact and its construction.
* `winner_source`: on any interleaving of attempts by any writers, an observed
  winner is the initial one or the published point of one applied attempt.
* `bound`, `bound_synced`: same-object output binding from one register
  observation and one durable object.
* Refusals: `stale_revision`, `fenced_epoch`, `refused_unchanged`,
  `competing_root`, `unsynced`, `incomplete_files`.
* Separating histories: `race`, `stale_sample`, `same_catalog`.
-/

namespace RTDB.System.Multi.RegisterWinner

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object Opens RootDisk RootPolicy RootRef RootWitness Transfer publish receiveMany selected_iff stopped syncWrites synced_value)
open RTDB.Log.RootObservation (Scope observe transfer_iff)
open NativePublication (Tagged Edit Inventory Proposal Point Reply cas empty)
open RecoveredImage (Header)

noncomputable section

section Origin

variable {D : Type}

/-- One conditional register write as a writer issues it: the tag it sampled
at its own read, its writer epoch and the edit. No reply field exists. -/
structure Attempt (D : Type) where
  sampled : Nat
  epoch : Nat
  op : Edit D

/-- The register value after this attempt. Refusals leave it unchanged. -/
def Attempt.step (a : Attempt D) (s : Tagged D) : Tagged D :=
  (cas s a.sampled a.epoch a.op).2

/-- The single CAS fact. Callers never carry a second success flag. -/
def Admitted (s : Tagged D) (a : Attempt D) (t : Tagged D) : Prop :=
  cas s a.sampled a.epoch a.op = (.applied, t)

theorem Admitted.fields {s t : Tagged D} {a : Attempt D} (h : Admitted s a t) :
    a.sampled = s.tag ∧ s.value.epoch ≤ a.epoch ∧
      t = ⟨s.tag + 1, s.value.edit a.epoch a.op⟩ := by
  unfold Admitted cas at h
  by_cases tag : a.sampled = s.tag
  · rw [ite_eq_right (fun ne => ne tag)] at h
    by_cases old : a.epoch < s.value.epoch
    · rw [ite_eq_left old] at h
      cases (Prod.mk.inj h).1
    · rw [ite_eq_right old] at h
      exact ⟨tag, Nat.le_of_not_lt old, (Prod.mk.inj h).2.symm⟩
  · rw [ite_eq_left tag] at h
    cases (Prod.mk.inj h).1

theorem admit (s : Tagged D) (a : Attempt D) (tag : a.sampled = s.tag)
    (fresh : s.value.epoch ≤ a.epoch) :
    Admitted s a ⟨s.tag + 1, s.value.edit a.epoch a.op⟩ := by
  unfold Admitted cas
  rw [ite_eq_right (fun ne => ne tag), ite_eq_right (Nat.not_lt.mpr fresh)]

/-- The root register as a seat: the tag is its version. -/
def register (D : Type) : _root_.Logkeeper.Seat.Register (Tagged D) (Attempt D) where
  version s := s.tag
  expected a := a.sampled
  admits s a := s.value.epoch ≤ a.epoch
  step s a := a.step s
  advances s a tag fresh :=
    congrArg (fun r : Reply × Tagged D => r.2.tag) (admit s a tag fresh)
  refuses s a no := by
    show (cas s a.sampled a.epoch a.op).2 = s
    unfold cas
    by_cases tag : a.sampled = s.tag
    · have old : a.epoch < s.value.epoch := Nat.lt_of_not_le fun fresh => no ⟨tag, fresh⟩
      rw [ite_eq_right (fun ne => ne tag), ite_eq_left old]
    · rw [ite_eq_left tag]

/-- Every applied write installs its writer's epoch, and none goes back. -/
def fence (D : Type) : _root_.Logkeeper.Seat.Fence (register D) where
  epoch s := s.value.epoch
  carries a := some a.epoch
  admitted s a e took same := by
    have fresh : s.value.epoch ≤ a.epoch := took.2
    exact Nat.le_trans fresh (Nat.le_of_eq (Option.some.inj same))
  installs s a took :=
    congrArg (fun r : Reply × Tagged D => r.2.value.epoch) (admit s a took.1 took.2)

/-- Attempts in arrival order at the register, from any number of writers. -/
def arrive (s : Tagged D) (as : List (Attempt D)) : Tagged D := (register D).run s as

/-- A refused attempt returns the durable value it found. -/
theorem refused_unchanged (s : Tagged D) (a : Attempt D)
    (refused : a.sampled ≠ s.tag ∨ a.epoch < s.value.epoch) : a.step s = s :=
  (register D).refuses s a fun took =>
    refused.elim (fun moved => moved took.1) (fun old => Nat.not_lt.mpr took.2 old)

/-- A stale revision is refused and changes nothing, whatever it proposes. -/
theorem stale_revision (s t : Tagged D) (a : Attempt D) (changed : a.sampled ≠ s.tag) :
    ¬ Admitted s a t ∧ a.step s = s :=
  ⟨fun h => changed h.fields.1, refused_unchanged s a (.inl changed)⟩

theorem fenced_epoch (s t : Tagged D) (a : Attempt D) (old : a.epoch < s.value.epoch) :
    ¬ Admitted s a t ∧ a.step s = s :=
  ⟨fun h => Nat.not_le.mpr old h.fields.2.1, refused_unchanged s a (.inr old)⟩

/-- After an applied attempt, no attempt under an older epoch is ever applied,
even one that sampled a fresh tag. -/
theorem successor_fences (s : Tagged D) (a b : Attempt D) (tag : a.sampled = s.tag)
    (fresh : s.value.epoch ≤ a.epoch) (old : b.epoch < a.epoch) (as : List (Attempt D)) :
    b.step (arrive (a.step s) as) = arrive (a.step s) as :=
  (fence D).fenced (s := s) (a := a) (b := b) ⟨tag, fresh⟩ rfl rfl old as

/-- The points an edit can make a winner of: a published add, the covered
newest proposal of a Hot edit, and the root of a park. Withheld proposals
and staging never publish. -/
def Publishes : Edit D → Nat → D → Prop
  | .add p publish, n, c => publish = true ∧ p = (n, c)
  | .hot _ newest _, n, c => newest = .covered (n, c)
  | .parked p, n, c => p = (n, c)

theorem add_origin (s : Inventory D) (m : Nat) (d : D) (publish : Bool) {n : Nat} {c : D}
    (won : ((s.add (m, d) publish).roots n).winner = some c) :
    (s.roots n).winner = some c ∨ (publish = true ∧ (m, d) = (n, c)) := by
  by_cases same : n = m
  · subst same
    cases publish
    · left
      simpa [NativePublication.Inventory.add, RecoveredImage.Register.add] using won
    · cases prior : (s.roots n).winner with
      | some e =>
        left
        simpa [NativePublication.Inventory.add, RecoveredImage.Register.add, Option.orElse, prior] using won
      | none =>
        right
        simp [NativePublication.Inventory.add, RecoveredImage.Register.add, Option.orElse, prior] at won
        subst won
        exact ⟨rfl, rfl⟩
  · left
    simpa [NativePublication.Inventory.add, same] using won

/-- Selection only keeps or clears an incumbent; it never creates one. -/
theorem select_origin (s : Inventory D) (epoch : Nat) (required : List Nat)
    (newest : Proposal D) (staging : Option (Point D)) {n : Nat} {c : D}
    (won : ((s.select epoch required newest staging).roots n).winner = some c) :
    (s.roots n).winner = some c := by
  cases newest <;> dsimp only [NativePublication.Inventory.select] at won <;>
    split at won <;> first | exact won | cases won

theorem propose_origin (s : Inventory D) (newest : Proposal D) {n : Nat} {c : D}
    (won : ((s.propose newest).roots n).winner = some c) :
    (s.roots n).winner = some c ∨ newest = .covered (n, c) := by
  cases newest with
  | absent => exact .inl won
  | covered p =>
    obtain ⟨m, d⟩ := p
    rcases add_origin s m d true won with old | ⟨_, eq⟩
    · exact .inl old
    · exact .inr (by rw [eq])
  | withheld p =>
    obtain ⟨m, d⟩ := p
    rcases add_origin s m d false won with old | ⟨never, _⟩
    · exact .inl old
    · cases never

theorem stage_origin (s : Inventory D) (staging : Option (Point D)) {n : Nat} {c : D}
    (won : ((s.stage staging).roots n).winner = some c) : (s.roots n).winner = some c := by
  cases staging with
  | none => exact won
  | some p =>
    obtain ⟨m, d⟩ := p
    rcases add_origin s m d false won with old | ⟨never, _⟩
    · exact old
    · cases never

theorem edit_origin (s : Inventory D) (epoch : Nat) (op : Edit D) {n : Nat} {c : D}
    (won : ((s.edit epoch op).roots n).winner = some c) :
    (s.roots n).winner = some c ∨ Publishes op n c := by
  cases op with
  | add p publish =>
    obtain ⟨m, d⟩ := p
    exact add_origin s m d publish won
  | hot required newest staging =>
    have staged : ((((s.select epoch required newest staging).propose newest).stage
        staging).roots n).winner = some c := won
    rcases propose_origin _ newest (stage_origin _ staging staged) with old | covered
    · exact .inl (select_origin s epoch required newest staging old)
    · exact .inr covered
  | parked p =>
    obtain ⟨m, d⟩ := p
    have cleared : ((({ s with latest := 0, roots := fun k => ⟨[], none, (s.roots k).pinned⟩ } :
        Inventory D).add (m, d) true).roots n).winner = some c := won
    rcases add_origin _ m d true cleared with old | ⟨_, eq⟩
    · simp at old
    · exact .inr eq

/-- One arrival either keeps the winner it found or is applied and publishes it. -/
theorem step_origin (s : Tagged D) (a : Attempt D) {n : Nat} {c : D}
    (won : ((a.step s).value.roots n).winner = some c) :
    (s.value.roots n).winner = some c ∨
      ((cas s a.sampled a.epoch a.op).1 = .applied ∧ Publishes a.op n c) := by
  by_cases tag : a.sampled = s.tag
  · by_cases old : a.epoch < s.value.epoch
    · rw [refused_unchanged s a (.inr old)] at won
      exact .inl won
    · have applied := admit s a tag (Nat.le_of_not_lt old)
      unfold Admitted at applied
      unfold Attempt.step at won
      rw [applied] at won ⊢
      rcases edit_origin s.value a.epoch a.op won with prior | pub
      · exact .inl prior
      · exact .inr ⟨rfl, pub⟩
  · rw [refused_unchanged s a (.inl tag)] at won
    exact .inl won

/-- Derive the winner from the observation. On any arrival order of any
writers' attempts, an observed winner is the initial one or was published by
exactly the applied attempt at a named position. No reply is consulted. -/
theorem winner_source (s : Tagged D) (as : List (Attempt D)) {n : Nat} {c : D}
    (won : ((arrive s as).value.roots n).winner = some c) :
    (s.value.roots n).winner = some c ∨
      ∃ pre a post, as = pre ++ a :: post ∧
        (cas (arrive s pre) a.sampled a.epoch a.op).1 = .applied ∧ Publishes a.op n c := by
  rcases Classical.em ((s.value.roots n).winner = some c) with old | absent
  · exact .inl old
  · obtain ⟨pre, a, post, split, _, before, now⟩ :=
      (register D).source (fun t => (t.value.roots n).winner = some c) as s absent won
    rcases step_origin (arrive s pre) a now with kept | ⟨applied, pub⟩
    · exact (before kept).elim
    · exact .inr ⟨pre, a, post, split, applied, pub⟩

/-- A slot that never had a winner and to which no attempt publishes stays empty. -/
theorem unpublished (s : Tagged D) (as : List (Attempt D)) {n : Nat} {c : D}
    (initial : (s.value.roots n).winner ≠ some c) (never : ∀ a ∈ as, ¬ Publishes a.op n c) :
    ((arrive s as).value.roots n).winner ≠ some c := by
  intro won
  rcases winner_source s as won with old | ⟨pre, a, post, split, _, pub⟩
  · exact initial old
  · exact never a (by simp [split]) pub

end Origin

section Binding

variable {R : Type} [DecidableEq R]

abbrev Obj (R : Type) := Object Nat (List R) (Header (List R))

open RegisterObservation (carried)

theorem carried_iff (obj : Obj R) (pin : Option (List R)) (catalog : List R) :
    carried obj pin catalog = some obj.witness.ref ↔
      obj.bytes.catalog = catalog ∧ (pin = none ∨ pin = some obj.witness.ref.root) := by
  unfold RegisterObservation.carried
  split
  · rename_i ok
    exact ⟨fun _ => ok, fun _ => rfl⟩
  · rename_i bad
    exact ⟨(fun h => by cases h), fun ok => absurd ok bad⟩

theorem carried_none (obj : Obj R) (pin : Option (List R)) (catalog : List R)
    (differs : obj.bytes.catalog ≠ catalog) : carried obj pin catalog = none := by
  unfold RegisterObservation.carried
  rw [ite_eq_right (fun ok => differs ok.1)]

private theorem resolved (obj : Obj R) (pin : Option (List R)) (candidate : RootWitness Nat (List R))
    (same : obj.witness.ref = candidate.ref) (slot : Option (List R)) :
    slot.bind (carried obj pin) = some candidate.ref ↔
      slot = some obj.bytes.catalog ∧ (pin = none ∨ pin = some candidate.ref.root) := by
  cases slot with
  | none => exact ⟨(fun h => by cases h), fun h => by cases h.1⟩
  | some c =>
    rw [← same]
    show carried obj pin c = some obj.witness.ref ↔ _
    rw [carried_iff]
    exact ⟨fun ⟨eq, ok⟩ => ⟨by rw [eq], ok⟩, fun ⟨eq, ok⟩ => ⟨Option.some.inj eq.symm, ok⟩⟩

/-- Same-object output binding. One coherent register observation `r` at the
sample `actual`, and one durable object under the candidate key, determine the
transfer. Admission of any particular attempt is not a premise: by
`winner_source` the winner was published by some applied attempt, and the
carried object, not the attempt, fixes the reference. -/
theorem bound (expected actual : Scope Nat) (r : Tagged (List R)) (n : Nat)
    (obj : Obj R) (pin : Option (List R)) (candidate : RootWitness Nat (List R))
    (same : obj.witness.ref = candidate.ref)
    (store : RootRef Nat (List R) → Option (Obj R)) (held : store candidate.ref = some obj)
    {policy : RootPolicy Nat (List R)} {hash : Header (List R) → List R} {noRoot : List R}
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch)
    (keys : List (RootRef Nat (List R))) :
    Transfer (observe expected actual (r.value.roots n).winner (fun _ => carried obj pin)
        candidate.ref, receiveMany store keys) policy hash noRoot candidate obj ↔
      actual = expected ∧ candidate.ref.db = actual.db ∧ candidate.ref.through = actual.through ∧
        (r.value.roots n).winner = some obj.bytes.catalog ∧
        (pin = none ∨ pin = some candidate.ref.root) ∧ candidate.ref ∈ keys := by
  rw [transfer_iff _ _ _ _ keys store held completed]
  constructor
  · rintro ⟨⟨fresh, db, through, found⟩, delivered⟩
    obtain ⟨won, allowed⟩ := (resolved obj pin candidate same _).mp found
    exact ⟨fresh, db, through, won, allowed, delivered⟩
  · rintro ⟨fresh, db, through, won, allowed, delivered⟩
    exact ⟨⟨fresh, db, through, (resolved obj pin candidate same _).mpr ⟨won, allowed⟩⟩, delivered⟩

/-- `bound` on lane 33's persisted bytes: the object is the last write to its
key before the completed barrier; later writes to other keys and an unsynced
suffix, including a lost rewrite of this key, are arbitrary. -/
theorem bound_synced (expected actual : Scope Nat) (r : Tagged (List R)) (n : Nat)
    (obj : Obj R) (pin : Option (List R)) (candidate : RootWitness Nat (List R))
    (same : obj.witness.ref = candidate.ref)
    (s : RootRef Nat (List R) → Option (Obj R))
    (before after pending : List (RootRef Nat (List R) × Obj R))
    (kept : ∀ e ∈ after, e.1 ≠ candidate.ref)
    {policy : RootPolicy Nat (List R)} {hash : Header (List R) → List R} {noRoot : List R}
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch)
    (keys : List (RootRef Nat (List R))) :
    let writes := before ++ [(candidate.ref, obj)] ++ after
    Transfer (observe expected actual (r.value.roots n).winner (fun _ => carried obj pin)
        candidate.ref, receiveMany (syncWrites s (writes ++ pending) writes.length) keys)
        policy hash noRoot candidate obj ↔
      actual = expected ∧ candidate.ref.db = actual.db ∧ candidate.ref.through = actual.through ∧
        (r.value.roots n).winner = some obj.bytes.catalog ∧
        (pin = none ∨ pin = some candidate.ref.root) ∧ candidate.ref ∈ keys :=
  bound expected actual r n obj pin candidate same
    (syncWrites s (before ++ [(candidate.ref, obj)] ++ after ++ pending)
      (before ++ [(candidate.ref, obj)] ++ after).length)
    (synced_value s candidate.ref obj before after pending kept) completed keys

/-- A pointer that selects nothing transfers nothing. -/
theorem unselected {D V : Type} [DecidableEq D] (store : RootRef Nat D → Option (Object Nat D V))
    {policy : RootPolicy Nat D} {hash : V → D} {noRoot : D}
    {candidate : RootWitness Nat D} {obj : Object Nat D V} :
    ¬ Transfer (none, store) policy hash noRoot candidate obj := by
  rintro ⟨selected, _⟩
  have pointer := ((selected_iff _ _ _ _).mp selected).1
  cases pointer

/-- A competing root at the observed slot. The carried object names another
catalog, so the read selects nothing, even if our attempt was admitted at an
earlier generation and its object is durable. -/
theorem competing_root (expected actual : Scope Nat) (slot : Option (List R)) (other : List R)
    (won : slot = some other) (obj : Obj R) (pin : Option (List R))
    (differs : obj.bytes.catalog ≠ other) (key : RootRef Nat (List R)) :
    observe expected actual slot (fun _ => carried obj pin) key = none := by
  subst won
  have gone := carried_none obj pin other differs
  simp [observe, gone]

theorem competing_transfer (expected actual : Scope Nat) (r : Tagged (List R)) (n : Nat)
    (other : List R) (won : (r.value.roots n).winner = some other)
    (obj : Obj R) (pin : Option (List R)) (differs : obj.bytes.catalog ≠ other)
    (candidate : RootWitness Nat (List R)) (store : RootRef Nat (List R) → Option (Obj R))
    {policy : RootPolicy Nat (List R)} {hash : Header (List R) → List R} {noRoot : List R} :
    ¬ Transfer (observe expected actual (r.value.roots n).winner (fun _ => carried obj pin)
        candidate.ref, store) policy hash noRoot candidate obj := by
  rw [competing_root expected actual _ other won obj pin differs]
  exact unselected store

/-- Crash before the barrier: an object scheduled but not persisted is absent,
and a correct winner and pointer alone transfer nothing. -/
theorem unsynced {D V : Type} [DecidableEq D] (pointer : Option (RootRef Nat D))
    (store : RootRef Nat D → Option (Object Nat D V)) (keys : List (RootRef Nat D))
    {policy : RootPolicy Nat D} {hash : V → D} {noRoot : D}
    {candidate : RootWitness Nat D} {obj : Object Nat D V}
    (missing : store candidate.ref = none) :
    ¬ Transfer (pointer, receiveMany store keys) policy hash noRoot candidate obj := by
  rintro ⟨selected, _⟩
  have got := ((selected_iff _ _ _ _).mp selected).2.2
  simp [receiveMany, missing] at got

end Binding

section Files

variable {F B V Image : Type}

/-- All files a root names, in its order. One missing file blocks the list. -/
def gather (files : F → Option B) : List F → Option (List B)
  | [] => some []
  | f :: fs => (files f).bind fun b => (gather files fs).map (b :: ·)

theorem gather_missing (files : F → Option B) (f : F) (missing : files f = none) :
    ∀ fs : List F, f ∈ fs → gather files fs = none
  | [], mem => by cases mem
  | g :: gs, mem => by
    rcases List.mem_cons.mp mem with same | rest
    · subst same
      simp [gather, missing]
    · have tail := gather_missing files f missing gs rest
      cases held : files g <;> simp [gather, held, tail]

/-- The consumer's partial decoder over the six publication files a root
names (batches, receipts, deadlines, material, changes, places; see
`NativePublication.Prepared.files`). The root bytes alone open nothing. -/
def openFiles (files : F → Option B) (needs : V → List F)
    (assemble : V → List B → Option Image) (bytes : V) : Option Image :=
  (gather files (needs bytes)).bind (assemble bytes)

/-- Incomplete files. A selected, completed, durable root whose named file is
missing does not open, whatever the register winner and pointer say. -/
theorem incomplete_files {Db D : Type} [DecidableEq Db] [DecidableEq D]
    (disk : RootDisk Db D V) {policy : RootPolicy Db D} {hash : V → D} {noRoot : D}
    {candidate : RootWitness Db D}
    (files : F → Option B) (needs : V → List F) (assemble : V → List B → Option Image)
    (f : F) (missing : files f = none)
    (named : ∀ o, disk.2 candidate.ref = some o → f ∈ needs o.bytes) (image : Image) :
    ¬ Opens disk policy hash noRoot candidate (openFiles files needs assemble) image :=
  stopped disk _ image (.inr (.inr fun o held => .inr (.inr (by
    simp [openFiles, gather_missing files f missing _ (named o held)]))))

end Files

section Histories

def coverA : Edit Nat := .hot [] (.covered (11, 20)) none
def coverB : Edit Nat := .hot [] (.covered (11, 30)) none

/-- Positive construction and race. Two writers sample the same tag; the first
arrival is admitted, the second refused unchanged, and the read names A's
catalog. `winner_source` identifies the applied arrival from the read. -/
theorem race :
    let start : Tagged Nat := ⟨0, empty Nat⟩
    let r := arrive start [⟨0, 2, coverA⟩, ⟨0, 2, coverB⟩]
    Admitted start ⟨0, 2, coverA⟩ ⟨1, (empty Nat).edit 2 coverA⟩ ∧
    (cas ((⟨0, 2, coverA⟩ : Attempt Nat).step start) 0 2 coverB).1 = .conflict ∧
    r.tag = 1 ∧ (r.value.roots 11).winner = some 20 := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Stale sample with refetch. B wins first. A's delayed attempt on the old
tag is refused; A's retry on the refetched tag is applied but the incumbent
stays, so A's catalog is never the winner. -/
theorem stale_sample :
    let first := (⟨0, 2, coverB⟩ : Attempt Nat).step ⟨0, empty Nat⟩
    (cas first 0 2 coverA).1 = .conflict ∧ (cas first 1 2 coverA).1 = .applied ∧
    (((⟨1, 2, coverA⟩ : Attempt Nat).step first).value.roots 11).winner = some 30 ∧
    (((⟨1, 2, coverA⟩ : Attempt Nat).step first).value.roots 11).winner ≠ some 20 := by
  refine ⟨rfl, rfl, rfl, ?_⟩
  exact show (some 30 : Option Nat) ≠ some 20 by decide

/-- Separating history: two different writers publishing the same catalog
leave identical register reads. The read identifies the catalog and hence the
carried object, never the attempt or its writer, so no consumer may infer
"my CAS succeeded" from a matching winner. -/
theorem same_catalog :
    let start : Tagged Nat := ⟨0, empty Nat⟩
    let mine := arrive start [⟨0, 2, coverA⟩, ⟨0, 3, coverA⟩]
    let theirs := arrive start [⟨0, 3, coverA⟩, ⟨0, 2, coverA⟩]
    (mine.value.roots 11).winner = (theirs.value.roots 11).winner ∧
    (cas start 0 2 coverA).1 = .applied ∧
    (cas ((⟨0, 3, coverA⟩ : Attempt Nat).step start) 0 2 coverA).1 = .conflict := by
  exact ⟨rfl, rfl, rfl⟩

end Histories

end

end RTDB.System.Multi.RegisterWinner
