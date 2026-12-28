import RTDB.Log.Contract
import Logkeeper.Catalog
import RTDB.Erase.Scope
import RTDB.Reclaim.Provider

namespace RTDB.Erase.Ledger

/-- The remembered position is capped by the request and by the predecessor of the first debt.
At zero natural subtraction leaves the ledger at zero. -/
def settledPrefix (asked first settled : Nat) : Prop :=
  settled = min asked (first - 1)

/-- In a listing of positive positions, the remembered prefix excludes every unpaid entry.
Any larger prefix within the request would cross at least one of them. -/
theorem maximal_settled_prefix {owed : List Nat} {asked first settled : Nat}
    (positive : 0 < first) (present : first ∈ owed) (earliest : ∀ p ∈ owed, first ≤ p)
    (cut : settledPrefix asked first settled) :
    settled ≤ asked ∧ (∀ p ∈ owed, settled < p) ∧
      ∀ n : Nat, n ≤ asked → (∀ p ∈ owed, n < p) → n ≤ settled := by
  unfold settledPrefix at cut
  rw [Nat.min_def] at cut
  refine ⟨?_, ?_, ?_⟩
  · split at cut <;> omega
  · intro p hp
    have lower := earliest p hp
    split at cut <;> omega
  · intro n upper excludes
    have prior := excludes first present
    split at cut <;> omega

#print axioms maximal_settled_prefix

/-- A durable marker, positive work or an intent without a result requires a log lookup. -/
def punctureTrace (marked : Bool) (swept : Nat) (unfinished : Bool) : Bool :=
  marked || decide (0 < swept) || unfinished

inductive PunctureDebt where
  | clear
  | record
  | markerAndRecord

/-- A carried record settles the obligation even if its marker has since disappeared. -/
def punctureDebt (marked : Bool) (swept : Nat) (unfinished carried : Bool) : PunctureDebt :=
  if carried then .clear
  else if marked then .record
  else if punctureTrace marked swept unfinished then .markerAndRecord
  else .clear

theorem no_trace_needs_no_lookup {marked unfinished : Bool} {swept : Nat}
    (absent : punctureTrace marked swept unfinished = false) (carried : Bool) :
    punctureDebt marked swept unfinished carried = .clear := by
  cases marked with
  | false => cases carried <;> simp [punctureDebt, absent]
  | true => simp [punctureTrace] at absent

/-- Repairing the base marker makes the debt discoverable to the writer.
Only the separate record for the member's log discharges it. -/
theorem repair_lost_puncture_marker {swept : Nat} {unfinished : Bool}
    (work : 0 < swept ∨ unfinished = true) :
    punctureDebt false swept unfinished false = .markerAndRecord ∧
    punctureDebt true swept unfinished false = .record ∧
    ∀ marked : Bool, punctureDebt marked swept unfinished true = .clear := by
  cases swept <;> cases unfinished <;> simp [punctureDebt, punctureTrace] at work ⊢

#print axioms no_trace_needs_no_lookup
#print axioms repair_lost_puncture_marker

variable {Unit : Type}

def rewrite (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter tainted

def rewrap (tainted : Unit → Bool) (live : List Unit) : List Unit := live.filter fun name => !tainted name

theorem plan_partition (tainted : Unit → Bool) (live : List Unit) (name : Unit) :
    (name ∈ rewrite tainted live ↔ name ∈ live ∧ tainted name = true) ∧
    (name ∈ rewrap tainted live ↔ name ∈ live ∧ tainted name = false) := by
  simp [rewrite, rewrap]

structure ManifestEntry (Unit : Type) where
  name : Unit
  generation : Nat

def publication_tag (current generation : Nat) (dirty : Bool) : Nat :=
  if current ≠ generation then 1 else if dirty then 2 else 0

def admit_publish (tainted : Unit → Bool) (generation : Nat)
    (entries : List (ManifestEntry Unit)) : Bool := entries.all fun entry =>
  publication_tag generation entry.generation (tainted entry.name) == 0

theorem publish_clean_after_arm {tainted : Unit → Bool} {generation : Nat}
    {entries : List (ManifestEntry Unit)} (admitted : admit_publish tainted generation entries = true)
    {entry : ManifestEntry Unit} (published : entry ∈ entries) :
    entry.generation = generation ∧ tainted entry.name = false := by
  unfold admit_publish at admitted
  have clean := List.all_eq_true.mp admitted entry published
  by_cases same : generation = entry.generation
  · refine ⟨same.symm, ?_⟩
    cases dirty : tainted entry.name <;> simp [publication_tag, same, dirty] at clean ⊢
  · simp [publication_tag, same] at clean

/-- One protection, newest first. The successor of u64::MAX denotes Exhausted.
These are admitted closes, never a listing of surviving rows. -/
def generationFloor : List Nat → Nat
  | [] => 0
  | g :: past => max (generationFloor past) (g + 1)

theorem floor_admits (past : List Nat) (g : Nat) :
    generationFloor past ≤ g ↔ ∀ closed ∈ past, closed < g := by
  induction past with
  | nil => simp [generationFloor]
  | cons c past ih =>
    rw [generationFloor, List.forall_mem_cons, ← ih]
    omega

/-- The custody head compares versions, never physical root positions or
protection generations. Each successful fence joins another inclusive cut.
A stale read can supply neither a matching tag nor a new write. -/
theorem fork_cas_admits (observed current : Nat) (past : List Nat) (version : Nat) :
    (decide (observed = current) && decide (generationFloor past ≤ version)) = true ↔
      observed = current ∧ ∀ cut ∈ past, cut < version := by
  simp [floor_admits]

/-- At one parent, split first acquisitions at the successful floor CAS.
The suffix consists of attempts reaching this gate, after other refusals.
Neither retries nor lost responses remove a prefix identity. -/
theorem fork_fence_partition (before after : List (Nat × Nat)) (cut child version : Nat)
    (old : version ≤ cut) :
    (child, version) ∈ before ++ after.filter (fun birth => decide (cut < birth.2)) ↔
      (child, version) ∈ before := by
  simp [List.mem_filter, Nat.not_lt_of_ge old]

/-- The rescan consumes names only. Membership says nothing about the
contents of an upload completed by a second attempt for the same name. -/
theorem fork_fence_review (before after : List (Nat × Nat)) (cut child version : Nat)
    (reviewed otherNames settled : List Nat)
    (covered : reviewed.all (fun name => decide (name ∈ settled)) = true)
    (rescan : (before.map Prod.fst ++ otherNames).Perm reviewed)
    (acquired : (child, version) ∈ before ++ after.filter (fun birth => decide (cut < birth.2))) :
    child ∈ settled ∨ cut < version := by
  by_cases old : version ≤ cut
  · have prior := (fork_fence_partition before after cut child version old).mp acquired
    have member : child ∈ reviewed := by
      apply rescan.mem_iff.mp
      exact List.mem_append.mpr (Or.inl (List.mem_map.mpr ⟨(child, version), prior, rfl⟩))
    exact Or.inl (of_decide_eq_true (List.all_eq_true.mp covered child member))
  · exact Or.inr (Nat.lt_of_not_ge old)

theorem fork_fence_control :
    (7, 4) ∈ ([(7, 4)] : List (Nat × Nat)) ∧
    (7, 4) ∉ ([(7, 4), (8, 5)] : List (Nat × Nat)).filter (fun birth => decide (4 < birth.2)) ∧
    (8, 5) ∈ ([(7, 4), (8, 5)] : List (Nat × Nat)).filter (fun birth => decide (4 < birth.2)) := by
  decide

section Staging

open RTDB.Reclaim.Provider.Fork

/-- A repeated child need not append its name. Its admission reads the
parent floor after publishing Writing. A head read at or beyond the fence
includes the cut, even if the same child was already held. -/
theorem retry_requires_payments {book : Attempts} {domain child id : Nat}
    {pages : List Page} {a : Attempt} {past : List Nat}
    {version cut readAt fence start stop : Nat}
    (old : version ≤ cut) (writing : a.writing ≤ readAt)
    (monotone : fence ≤ readAt → cut ∈ past)
    (accepted : generationFloor past ≤ version)
    (order : fence ≤ start) (span : start ≤ stop)
    (listed : Covers book domain child pages start stop)
    (clear : observed book domain child pages = false)
    (row : book domain child id = some a) (keyed : a.Keyed domain child id) :
    a.drained ≤ stop ∧ ∀ d ∈ a.uploads, d.atKey domain child id ∧
      ∃ trial ∈ d.trials, trial.1 ≤ stop ∧
      trial.2.receipt = d.slot ∧ paidAt d.handle d.slot trial.2.observation = true ∧
      trial.2.current = some d.slot ∧ trial.2.payment.landed = true := by
  have early : readAt < fence := by
    apply Nat.lt_of_not_ge
    intro late
    exact (Nat.not_lt_of_ge old) ((floor_admits past version).mp accepted cut (monotone late))
  have prior : a.writing ≤ start := by omega
  exact scan_requires_payments prior span listed clear row keyed

/-- From the last drain transition of a fixed family, count windows of
joint provider and register service. Later scans can still observe unrelated
new writers. No bound on a Collect dispatch or status delivery follows. -/
theorem retry_service (family : List Debt) (start window : Nat)
    (service : ∀ t ≥ start, remaining family t ≠ [] →
      ∃ d ∈ family, d.paid t = false ∧ ∃ trial ∈ d.trials,
        t < trial.1 ∧ trial.1 ≤ t + window ∧ Service d.handle d.slot trial.2)
    (a : Attempt) (drained : a.drained ≤ start)
    (included : ∀ d ∈ a.uploads, d ∈ family)
    (t : Nat) (later : start + (remaining family start).length * window ≤ t) :
    a.blocks t = false := by
  have empty := bounded_settlement family start window service
  have paid : ∀ d ∈ a.uploads, d.paid t = true := by
    intro d mem
    apply Debt.paid_later later
    cases h : d.paid (start + (remaining family start).length * window) with
    | true => rfl
    | false =>
      have held : d ∈ remaining family (start + (remaining family start).length * window) :=
        List.mem_filter.mpr ⟨included d mem, by simp [h]⟩
      rw [empty] at held
      cases held
  have closed : ¬ t < a.drained := by omega
  have none : (a.uploads.any fun d => !d.paid t) = false := by
    simpa [List.any_eq_false] using paid
  simp [Attempt.blocks, closed, none]

theorem same_child_control :
    observed Pages.book 3 1 [⟨3, 1, [(4, 1)], none⟩] = false ∧
    observed Pages.book 3 1 [Pages.first, Pages.second] = true ∧
    observed Pages.book 3 1 [Pages.restart] = false := by
  decide

/-- For one completed birth object, use transition times in a finite prefix.
A time beyond the prefix denotes an unfinished step. The claim is published
before transfer and remains until root adoption or regional key settlement.
A rooted object may subsequently pass to retirement and then to a lease.
The release times need not coincide with the successor's acquisition. -/
structure BirthCopy where
  claim : Nat
  transfer : Nat
  release : Nat
  rooted : Nat
  unroot : Nat
  retired : Nat
  forget : Nat
  sealedAt : Nat
  deadline : Nat

/-- Production ordering for the two release paths. The time of sealing
includes recording the final lease. No assumption that cleanup finishes. -/
def BirthCopy.ordered (c : BirthCopy) : Prop :=
  c.claim ≤ c.transfer ∧
  (c.sealedAt ≤ c.release ∨
    (c.rooted ≤ c.release ∧ c.retired ≤ c.unroot ∧ c.sealedAt ≤ c.forget))

/-- The scan follows an unproven object through its owners. A reviewed
root excluding the subject can discharge the object independently. -/
def BirthCopy.held (c : BirthCopy) (claims roots retirements leases lower : Nat)
    (cleanRoot : Bool) : Prop :=
  ((c.claim ≤ claims ∧ claims < c.release) ∨
   (c.rooted ≤ roots ∧ roots < c.unroot)) ∧ cleanRoot = false ∨
  (c.retired ≤ retirements ∧ retirements < c.forget) ∨
  (c.sealedAt ≤ leases ∧ lower < c.deadline)

theorem retry_material {book : Attempts} {domain child id : Nat}
    {pages : List Page} {a : Attempt} {past : List Nat}
    {version cut readAt fence start stop claims roots retirements leases lower : Nat}
    {c : BirthCopy} {cleanRoot : Bool}
    (old : version ≤ cut) (writing : a.writing ≤ readAt)
    (monotone : fence ≤ readAt → cut ∈ past)
    (accepted : generationFloor past ≤ version)
    (order : fence ≤ start) (span : start ≤ stop)
    (listed : Covers book domain child pages start stop)
    (clear : observed book domain child pages = false)
    (row : book domain child id = some a) (keyed : a.Keyed domain child id)
    (completed : c.transfer ≤ a.drained) (handoff : c.ordered)
    (scan : stop ≤ claims ∧ claims ≤ roots ∧ roots ≤ retirements ∧ retirements ≤ leases)
    (review : ¬ c.held claims roots retirements leases lower cleanRoot) :
    cleanRoot = true ∨ (c.sealedAt ≤ leases ∧ c.deadline ≤ lower) := by
  have drained := (retry_requires_payments old writing monotone accepted order span
    listed clear row keyed).1
  by_cases clean : cleanRoot = true
  · exact Or.inl clean
  have dirty : cleanRoot = false := by
    cases cleanRoot with
    | false => rfl
    | true => exact False.elim (clean rfl)
  rcases scan with ⟨s₁, s₂, s₃, s₄⟩
  have prior := handoff.1
  have released : c.release ≤ claims := by
    apply Nat.le_of_not_gt
    intro late
    exact review (Or.inl ⟨Or.inl ⟨by omega, late⟩, dirty⟩)
  have sealed : c.sealedAt ≤ leases := by
    rcases handoff.2 with direct | ⟨adopt, retire, sealed'⟩
    · omega
    have moved : c.unroot ≤ roots := by
      apply Nat.le_of_not_gt
      intro late
      exact review (Or.inl ⟨Or.inr ⟨by omega, late⟩, dirty⟩)
    have forgotten : c.forget ≤ retirements := by
      apply Nat.le_of_not_gt
      intro late
      exact review (Or.inr (Or.inl ⟨by omega, late⟩))
    omega
  exact Or.inr ⟨sealed, Nat.le_of_not_gt fun late => review (Or.inr (Or.inr ⟨sealed, late⟩))⟩

/-- A scan before payment can see neither the claim nor its successor.
The same drained register and the same archived review allow either result. -/
theorem finished_copy_control :
    let copy : BirthCopy := ⟨4, 5, 9, 20, 20, 20, 20, 8, 12⟩
    observed Pages.book 3 1 [Pages.restart] = false ∧
    copy.ordered ∧ ¬ copy.held 1 1 1 1 1 false ∧
    copy.held 6 6 6 6 6 false ∧ copy.held 9 9 9 9 10 false ∧
    ¬ copy.held 12 12 12 12 12 false := by
  simp [BirthCopy.ordered, BirthCopy.held, same_child_control.2.2]

#print axioms retry_material
#print axioms finished_copy_control

#print axioms retry_requires_payments
#print axioms retry_service

end Staging

#print axioms fork_cas_admits
#print axioms fork_fence_partition
#print axioms fork_fence_review

/-- Only the arm contributes to its notice. The next local snapshot also
includes the predecessor, even if a restore has rewound every data row. -/
theorem floor_join (arm past : List Nat) :
    generationFloor (arm ++ past) = max (generationFloor past) (generationFloor arm) := by
  induction arm with
  | nil => simp [generationFloor]
  | cons c arm ih => simp only [List.cons_append, generationFloor, ih, Nat.max_assoc]

def familyMaximum : Nat → Option Nat
  | 0 => none
  | n + 1 => some n

theorem family_roundtrip (floor : Nat) :
    (familyMaximum floor).elim 0 Nat.succ = floor := by
  cases floor <;> rfl

theorem family_admits (arm prior : List Nat) (g : Nat) :
    max (generationFloor prior) ((familyMaximum (generationFloor arm)).elim 0 Nat.succ) ≤ g ↔
      ∀ closed ∈ arm ++ prior, closed < g := by
  rw [family_roundtrip, ← floor_join, floor_admits]

/-- GenerationBelowFloor reports the exact minimum before consulting a lease.
None inside an available answer means this gate passed, not that the write landed. -/
def floorProbe (floor g : Nat) : Option (Option Nat) :=
  some (if g < floor then some floor else none)

def floorFuture (past : List Nat) :=
  Logkeeper.Catalog.Factors.future
    (RTDB.Log.Contract.Replay.guardStep (fun (_ : List Nat) (g : Nat) => g < 2 ^ 64)
      (fun history g => g :: history))
    (fun history => floorProbe (generationFloor history)) (some past)

theorem floor_factor (past : List Nat) :
    floorFuture past = Logkeeper.Catalog.Factors.future
      (RTDB.Log.Contract.Replay.guardStep (fun (_ : Nat) (g : Nat) => g < 2 ^ 64)
        (fun floor g => max floor (g + 1))) floorProbe (some (generationFloor past)) := by
  symm
  exact Logkeeper.Catalog.Factors.future_guarded
    (fun (_ : List Nat) (g : Nat) => g < 2 ^ 64) (fun history g => g :: history)
    (fun (_ : Nat) (g : Nat) => g < 2 ^ 64) (fun floor g => max floor (g + 1))
    generationFloor (fun _ => True) (fun history => floorProbe (generationFloor history))
    floorProbe (fun _ _ _ => Iff.rfl) (fun _ _ _ _ => ⟨trivial, rfl⟩)
    (fun _ _ _ => rfl) past trivial

theorem floor_minimal (a b : List Nat) :
    floorFuture a = floorFuture b ↔ generationFloor a = generationFloor b := by
  rw [floor_factor, floor_factor]
  constructor
  · intro same
    have probe_inj (x y : Nat) (eq : floorProbe x 0 = floorProbe y 0) : x = y := by
      cases x <;> cases y <;> simp [floorProbe] at eq ⊢ <;> assumption
    apply probe_inj
    exact ((Logkeeper.Catalog.Factors.step_iff
      (fun (_ : Nat) (g : Nat) => g < 2 ^ 64) (fun floor g => max floor (g + 1))
      floorProbe (generationFloor a) (generationFloor b)).mp same).1 0
  · intro same
    rw [same]

theorem same_floor_distinct_duties :
    floorFuture [4, 1] = floorFuture [4] ∧ (1 : Nat) ∈ [4, 1] ∧ (1 : Nat) ∉ [4] ∧
      familyMaximum (generationFloor [1]) ≠ familyMaximum (generationFloor [1, 4]) := by
  rw [floor_minimal]
  decide

theorem single_publication (dirty : Unit → Bool) (name : Unit) (current g : Nat) :
    admit_publish dirty current [⟨name, g⟩] = true ↔ g = current ∧ dirty name = false := by
  constructor
  · intro accepted
    exact publish_clean_after_arm accepted (entry := ⟨name, g⟩) (by simp)
  · rintro ⟨rfl, clean⟩
    simp [admit_publish, publication_tag, clean]

theorem reopened_publication (past : List Nat) (dirty : Unit → Bool)
    (name : Unit) (current g : Nat) :
    (generationFloor past ≤ g ∧ admit_publish dirty current [⟨name, g⟩] = true) ↔
      (∀ closed ∈ past, closed < g) ∧ g = current ∧ dirty name = false := by
  rw [floor_admits, single_publication]

/-- The selected request carries exact protection identities. Only the matching
    closes affect this probe, including after the receipt body is masked. -/
def closesFor (p : Nat) (units : List (Nat × Nat)) : List Nat :=
  units.filterMap fun u => if u.1 = p then some u.2 else none

theorem checkpoint_join (p : Nat) (prior suffix : List (Nat × Nat)) :
    generationFloor (closesFor p (prior ++ suffix)) =
      max (generationFloor (closesFor p prior)) (generationFloor (closesFor p suffix)) := by
  unfold closesFor
  rw [List.filterMap_append, floor_join, Nat.max_comm]

theorem checkpoint_publication (p : Nat) (prior suffix : List (Nat × Nat))
    (dirty : Unit → Bool) (name : Unit) (current g : Nat) :
    (max (generationFloor (closesFor p prior)) (generationFloor (closesFor p suffix)) ≤ g ∧
      admit_publish dirty current [⟨name, g⟩] = true) ↔
      (∀ closed ∈ closesFor p (prior ++ suffix), closed < g) ∧ g = current ∧ dirty name = false := by
  rw [← checkpoint_join, reopened_publication]

/-! The selected arm and the family notice (GenerationFloors::of_arm,
check_generation_floors, GenerationFloors::purged). A protection is its
identity, not the digest of a whole unit. The selected operations, their
erase units (empty for non-erases), and the unit decoder are inputs. -/

variable {Op Raw : Type}

def armUnits (erase : Op → List Raw) (decode : Raw → Option (Nat × Nat)) (ops : List Op) :=
  ops.flatMap fun op => (erase op).filterMap decode

theorem closesFor_mem (p g : Nat) (units : List (Nat × Nat)) :
    g ∈ closesFor p units ↔ (p, g) ∈ units := by
  simp only [closesFor, List.mem_filterMap]
  constructor
  · rintro ⟨⟨k, n⟩, mem, dec⟩
    simp at dec
    obtain ⟨rfl, rfl⟩ := dec
    exact mem
  · intro mem
    exact ⟨(p, g), mem, by simp⟩

theorem arm_close_iff (erase : Op → List Raw) (decode : Raw → Option (Nat × Nat))
    (ops : List Op) (p g : Nat) :
    g ∈ closesFor p (armUnits erase decode ops) ↔
      ∃ op ∈ ops, ∃ raw ∈ erase op, decode raw = some (p, g) := by
  simp only [closesFor_mem, armUnits, List.mem_flatMap, List.mem_filterMap]

/-- The expected section is absent iff there are no recognized closes.
A close of generation zero still produces an entry. -/
def armSection (units : List (Nat × Nat)) : Option (Nat → Nat) :=
  if units.isEmpty then none else some fun p => generationFloor (closesFor p units)

def armNotice (evidence : Option (Nat → Nat)) (p : Nat) : Option Nat :=
  evidence.bind fun floor => familyMaximum (floor p)

theorem notice_before_join (units : List (Nat × Nat)) (p : Nat) :
    armNotice (armSection units) p = familyMaximum (generationFloor (closesFor p units)) := by
  cases units <;> rfl

/-- One point of the map updated by GenerationFloors::close. -/
def raisePoint (p floor : Nat) (u : Nat × Nat) : Nat :=
  if u.1 = p then max floor (u.2 + 1) else floor

theorem raised_point (p current : Nat) (units : List (Nat × Nat)) :
    units.foldl (raisePoint p) current =
      max current (generationFloor (closesFor p units)) := by
  induction units generalizing current with
  | nil => simp [closesFor, generationFloor]
  | cons u us ih =>
    rw [List.foldl_cons, ih]
    by_cases hit : u.1 = p
    · simp [closesFor, raisePoint, hit, generationFloor, Nat.max_assoc, Nat.max_comm]
    · simp [closesFor, raisePoint, hit]

/-- Iterating the erase operations at any preexisting point is extensionally
the same as joining its previous floor with the arm's notification. -/
theorem iterated_closes (erase : Op → List Raw) (decode : Raw → Option (Nat × Nat))
    (ops : List Op) (p current : Nat) :
    ops.foldl (fun floor op => ((erase op).filterMap decode).foldl (raisePoint p) floor) current =
      max current ((armNotice (armSection (armUnits erase decode ops)) p).elim 0 Nat.succ) := by
  rw [notice_before_join, family_roundtrip, ← raised_point]
  simp [armUnits, List.foldl_flatMap]

theorem closed_maximum (gs : List Nat) (g : Nat) :
    familyMaximum (generationFloor gs) = some g ↔ g ∈ gs ∧ ∀ n ∈ gs, n ≤ g := by
  have observed : familyMaximum (generationFloor gs) = some g ↔ generationFloor gs = g + 1 := by
    cases generationFloor gs <;> simp [familyMaximum]
  rw [observed]
  constructor
  · intro floor
    have le := (floor_admits gs (g+1)).mp (by omega)
    refine ⟨?_, fun n hn => Nat.le_of_lt_succ (le n hn)⟩
    apply Classical.byContradiction
    intro absent
    have small : generationFloor gs ≤ g := (floor_admits gs g).mpr (by
      intro n hn
      have := le n hn
      have : n ≠ g := fun eq => absent (eq ▸ hn)
      omega)
    omega
  · rintro ⟨found, top⟩
    have gt := (floor_admits gs (generationFloor gs)).mp (by omega) g found
    have le := (floor_admits gs (g+1)).mpr (fun n hn => Nat.lt_succ_of_le (top n hn))
    omega

/-- At every protection the notice reports a generation actually closed
by the selected arm, and covers all and only that arm's raises. A larger
predecessor floor cannot create or change a notice. -/
theorem selected_notice_exact (erase : Op → List Raw) (decode : Raw → Option (Nat × Nat))
    (ops : List Op) (evidence : Option (Nat → Nat))
    (checked : evidence = armSection (armUnits erase decode ops)) (p g : Nat) :
    armNotice evidence p = some g ↔
      (∃ op ∈ ops, ∃ raw ∈ erase op, decode raw = some (p, g)) ∧
      ∀ n, (∃ op ∈ ops, ∃ raw ∈ erase op, decode raw = some (p, n)) → n ≤ g := by
  rw [checked, notice_before_join, closed_maximum]
  simp only [arm_close_iff]

/-- The point view of GenerationFloors::require. The outer option denotes
whether a publication was supplied. Absence from a supplied sparse map
is an exhausted protection. In the floor model 2^64 denotes Exhausted. -/
inductive GenerationCheck where
  | admitted
  | below (minimum : Nat)
  | unavailable
  deriving DecidableEq

def checkGeneration (floor g : Nat) (live : Option (Option Nat)) : GenerationCheck :=
  if g < floor then .below floor
  else match live with
    | none => .unavailable
    | some none => .below (2^64)
    | some (some value) =>
      if value = g then .admitted
      else if g < value then .below value else .unavailable

theorem checkGeneration_exact (floor g : Nat) (live : Option (Option Nat)) :
    checkGeneration floor g live = .admitted ↔ floor ≤ g ∧ live = some (some g) := by
  unfold checkGeneration
  split
  · simp [Nat.not_le.mpr (by assumption)]
  · rename_i h
    cases live with
    | none => simp
    | some value =>
      cases value with
      | none => simp
      | some v =>
        by_cases eq : v = g
        · simp [eq, Nat.le_of_not_gt h]
        · simp [eq]
          split <;> simp

/-- A notice and a local arm must give the same answer at a receiving
protection. A write clears exactly the predecessor and every selected
close at this protection, and must match its live generation. -/
theorem checked_family_admission (ops : List Op) (erase : Op → List Raw)
    (decode : Raw → Option (Nat × Nat)) (prior : List (Nat × Nat))
    (evidence : Option (Nat → Nat)) (checked : evidence = armSection (armUnits erase decode ops))
    (p g : Nat) (live : Option (Option Nat)) :
    checkGeneration (max (generationFloor (closesFor p prior))
      ((armNotice evidence p).elim 0 Nat.succ)) g live = .admitted ↔
      (∀ n, (p, n) ∈ prior → n < g) ∧
      (∀ op ∈ ops, ∀ raw ∈ erase op, ∀ n, decode raw = some (p, n) → n < g) ∧
      live = some (some g) := by
  rw [checked, notice_before_join, checkGeneration_exact, family_admits]
  simp only [List.mem_append, arm_close_iff]
  simp only [closesFor_mem]
  constructor
  · rintro ⟨le, pub⟩
    exact ⟨fun n hn => le n (.inr hn), fun op hop raw hr n hdec =>
      le n (.inl ⟨op, hop, raw, hr, hdec⟩), pub⟩
  · rintro ⟨before, selected, pub⟩
    refine ⟨?_, pub⟩
    rintro n (⟨op, hop, raw, hr, hdec⟩ | hn)
    · exact selected op hop raw hr n hdec
    · exact before n hn

/-- The gate must return the actual ordered floor before consulting the
publication. A future generation is not evidence that the lease is current. -/
theorem generation_refusal (floor g : Nat) (live : Option (Option Nat)) (n : Nat) :
    (checkGeneration floor g live = .below n ↔
      (g < floor ∧ n = floor) ∨ (floor ≤ g ∧
        ((live = some none ∧ n = 2^64) ∨ (live = some (some n) ∧ g < n)))) ∧
    (checkGeneration floor g live = .unavailable ↔
      floor ≤ g ∧ (live = none ∨ ∃ value, live = some (some value) ∧ value < g)) := by
  by_cases before : g < floor
  · simp [checkGeneration, before, Nat.not_le.mpr before, eq_comm]
  have ok := Nat.le_of_not_gt before
  cases live with
  | none => simp [checkGeneration, before, ok]
  | some value =>
    cases value with
    | none => simp [checkGeneration, before, ok, eq_comm]
    | some v =>
      by_cases eq : v = g
      · subst v; simp [checkGeneration, before]; omega
      · by_cases older : g < v
        · simp [checkGeneration, before, eq, ok, older]; omega
        · simp [checkGeneration, before, eq, ok, older]; omega

theorem control_selected_only :
    armNotice (armSection [(7, 0), (8, 9), (7, 0)]) 7 = some 0 ∧
    armNotice (armSection [(7, 0), (7, 5)]) 7 ≠ some 0 ∧
    armNotice (armSection [(8, 0)]) 7 = none ∧ armSection [] = none := by
  refine ⟨?_, ?_, ?_, rfl⟩ <;> decide

theorem control_exhaustion_and_missing :
    armNotice (armSection [(7, 2^64 - 1)]) 7 = some (2^64 - 1) ∧
    checkGeneration (2^64) (2^64 - 1) none = .below (2^64) ∧
    checkGeneration 0 0 none = .unavailable ∧
    checkGeneration 0 0 (some none) = .below (2^64) ∧
    checkGeneration 0 1 (some (some 0)) = .unavailable ∧
    checkGeneration 0 0 (some (some 1)) = .below 1 := by
  decide
/-! The wire tested by GenerationUnit::from_unit. Both numeric identities
are big endian. Keeping the protection's width fixed prevents two different
byte arrays from denoting one floor, even with leading zeroes. -/

def octetsLE : List UInt8 → Nat
  | [] => 0
  | b :: rest => b.toNat + 256 * octetsLE rest

private theorem octets_bound (xs : List UInt8) : octetsLE xs < 256 ^ xs.length := by
  induction xs with
  | nil => decide
  | cons b xs ih =>
    rw [octetsLE, List.length_cons, Nat.pow_succ]
    have := b.toNat_lt
    omega

private theorem octets_fixed {xs ys : List UInt8}
    (width : xs.length = ys.length) (same : octetsLE xs = octetsLE ys) : xs = ys := by
  induction xs generalizing ys with
  | nil => simpa using width.symm
  | cons b xs ih =>
    cases ys with
    | nil => simp at width
    | cons c ys =>
      rw [octetsLE, octetsLE] at same
      have := b.toNat_lt
      have := c.toNat_lt
      have head : b = c := UInt8.toNat_inj.mp (by omega)
      exact List.cons.injEq .. |>.mpr ⟨head, ih (by simpa using width) (by omega)⟩

def generationDomain : List UInt8 := "rtdb.generation-unit.v1".toUTF8.data.toList ++ [0]

def generationUnit (raw : List UInt8) : Option (Nat × Nat) :=
  let d := generationDomain.length
  let body := raw.drop d
  if raw.take d = generationDomain ∧ body.length = 40 then
    some (octetsLE (body.take 32).reverse, octetsLE (body.drop 32).reverse)
  else none

theorem generation_wire (raw : List UInt8) (p g : Nat) :
    generationUnit raw = some (p, g) ↔
      ∃ k n : List UInt8, raw = generationDomain ++ (k ++ n) ∧ k.length = 32 ∧ n.length = 8 ∧
        octetsLE k.reverse = p ∧ octetsLE n.reverse = g := by
  constructor
  · intro read
    unfold generationUnit at read
    dsimp only at read
    split at read
    · rename_i h
      obtain ⟨domain, size⟩ := h
      obtain ⟨key, gen⟩ := Prod.mk.inj (Option.some.inj read)
      refine ⟨_, _, ?_, ?_, ?_, key, gen⟩
      · rw [List.take_append_drop]
        simpa only [domain] using (List.take_append_drop generationDomain.length raw).symm
      · simp [size]
      · rw [List.length_drop, size]
    · cases read
  · rintro ⟨k, n, rfl, width, size, rfl, rfl⟩
    have take : (k ++ n).take 32 = k := by rw [← width]; simp
    have drop : (k ++ n).drop 32 = n := by rw [← width]; simp
    simp [generationUnit, width, size, take, drop]

theorem generation_unique {a b : List UInt8} {p g : Nat}
    (left : generationUnit a = some (p, g)) (right : generationUnit b = some (p, g)) :
    a = b ∧ p < 2 ^ 256 ∧ g < 2 ^ 64 := by
  obtain ⟨k, n, rfl, hk, hn, rfl, rfl⟩ := (generation_wire ..).mp left
  obtain ⟨l, m, rfl, hl, hm, key, gen⟩ := (generation_wire ..).mp right
  have keq := octets_fixed (by simp [hk, hl]) key
  have geq := octets_fixed (by simp [hn, hm]) gen
  simp only [List.reverse_inj] at keq geq
  have kp := octets_bound k.reverse
  have ng := octets_bound n.reverse
  rw [List.length_reverse, hk] at kp
  rw [List.length_reverse, hn] at ng
  exact ⟨by rw [keq, geq], kp, ng⟩

/-- Every maximum sent to a family identifies one exact raw unit of
the selected arm. Duplicate mentions identify the same bytes. This
says nothing about whether other closed units still need disposal. -/
theorem notice_unit {Op : Type} (erase : Op → List (List UInt8)) (ops : List Op)
    (evidence : Option (Nat → Nat)) (checked : evidence = armSection (armUnits erase generationUnit ops))
    {p g : Nat} (notice : armNotice evidence p = some g) :
    p < 2 ^ 256 ∧ g < 2 ^ 64 ∧
    ∃ op ∈ ops, ∃ raw ∈ erase op, generationUnit raw = some (p, g) ∧
      ∀ other, generationUnit other = some (p, g) → other = raw := by
  obtain ⟨⟨op, member, raw, selected, matchesUnit⟩, _⟩ :=
    (selected_notice_exact erase generationUnit ops evidence checked p g).mp notice
  obtain ⟨_, key, gen⟩ := generation_unique matchesUnit matchesUnit
  exact ⟨key, gen, op, member, raw, selected, matchesUnit,
    fun _ other => (generation_unique other matchesUnit).1⟩

theorem control_generation_wire :
    let prefixBytes := "rtdb.generation-unit.v1".toUTF8.data.toList
    let body : List UInt8 := List.replicate 31 0 ++ [1, 0, 0, 0, 0, 0, 0, 1, 2]
    generationUnit (prefixBytes ++ [0] ++ body) = some (1, 258) ∧
    generationUnit (prefixBytes ++ [1] ++ body) = none ∧
    generationUnit (prefixBytes ++ [0] ++ body ++ [0]) = none ∧
    generationUnit (prefixBytes ++ [0] ++ body.drop 1) = none := by
  decide +kernel

#print axioms iterated_closes
#print axioms selected_notice_exact
#print axioms checked_family_admission
#print axioms generation_refusal
#print axioms generation_wire
#print axioms generation_unique
#print axioms notice_unit

theorem protection_matters :
    generationFloor (closesFor 7 [(7, 4)]) = 5 ∧
    generationFloor (closesFor 7 [(8, 4)]) = 0 ∧
    generationFloor (closesFor 7 [(7, 0), (7, 4)]) = 5 := by
  decide

theorem publish_excludes_erased_material {tainted : Unit → Bool}
    {summary : Unit → Scope.Summary Table Iid} {erase : Scope.Erase Table Iid}
    {generation : Nat} {entries : List (ManifestEntry Unit)}
    (taintSound : ∀ name, (summary name).tainted erase → tainted name = true)
    (admitted : admit_publish tainted generation entries = true)
    {entry : ManifestEntry Unit} (published : entry ∈ entries)
    {event : Scope.Event Table Iid} (covers : (summary entry.name).covers event) :
    ¬ erase.material event := by
  intro material
  have dirty := taintSound entry.name (Scope.material_implies_tainted covers material)
  have clean := (publish_clean_after_arm admitted published).2
  simp [dirty] at clean

theorem erased_wrap_precedes_arm {tainted : Unit → Bool}
    {summary : Unit → Scope.Summary Table Iid} {erase : Scope.Erase Table Iid}
    {successor : Nat} {before : List (ManifestEntry Unit)}
    {after : List (Nat × List (ManifestEntry Unit))}
    (taintSound : ∀ name, (summary name).tainted erase → tainted name = true)
    (previous : ∀ entry ∈ before, entry.generation < successor)
    (subsequent : ∀ publication ∈ after, admit_publish tainted publication.1 publication.2 = true)
    {entry : ManifestEntry Unit} (recorded : entry ∈ before ++ after.flatMap Prod.snd)
    {event : Scope.Event Table Iid} (covers : (summary entry.name).covers event)
    (material : erase.material event) : entry.generation < successor := by
  rcases List.mem_append.mp recorded with original | published
  · exact previous entry original
  · obtain ⟨publication, isSubsequent, inManifest⟩ := List.mem_flatMap.mp published
    exact (publish_excludes_erased_material taintSound (subsequent publication isSubsequent)
      inManifest covers material).elim

inductive ClipAction where
  | keep | retargetFork | endOwner
  deriving DecidableEq

def clip_action (due readsOld isFork : Bool) : ClipAction :=
  if due && readsOld then
    if isFork then .retargetFork else .endOwner
  else .keep

theorem no_root_exempt (due readsOld isFork : Bool) :
    clip_action due readsOld isFork = .keep ↔ due = false ∨ readsOld = false := by
  cases due <;> cases readsOld <;> cases isFork <;> decide

theorem clip_unreaches_tainted_keys {oldKeys : Key → Prop}
    {live : Root → Prop} {reaches : Root → Key → Prop}
    (allLiveRootsClean : ∀ root key, live root → reaches root key → ¬ oldKeys key)
    {key : Key} (old : oldKeys key) : ¬ ∃ root, live root ∧ reaches root key := by
  rintro ⟨root, retained, reachesKey⟩
  exact allLiveRootsClean root key retained reachesKey old

structure RecoveryCover (Unit Key : Type) where
  image : Unit → Prop
  suffix : Unit → Prop
  sealingKey : Unit → Key

def RecoveryCover.needs (base : RecoveryCover Unit Key) (name : Unit) : Prop :=
  base.image name ∨ base.suffix name

def RecoveryCover.readable (base : RecoveryCover Unit Key) (present : Unit → Prop)
    (live : Key → Prop) : Prop :=
  ∀ name, base.needs name → present name ∧ live (base.sealingKey name)

theorem destroy_keeps_recovery {base : RecoveryCover Unit Key}
    {present : Unit → Prop} {live reachable : Key → Prop} {condemned : Key}
    (admissible : base.readable present live)
    (coverRoot : ∀ name, base.needs name → reachable (base.sealingKey name))
    (grant : ¬ reachable condemned) :
    base.readable present (fun key => live key ∧ key ≠ condemned) := by
  intro name needed
  rcases admissible name needed with ⟨stored, decryptable⟩
  refine ⟨stored, decryptable, ?_⟩
  intro equal
  exact grant (equal ▸ coverRoot name needed)

theorem disposal_preserves_fork (isFork : Bool) :
    clip_action true true isFork = .endOwner ↔ isFork = false := by
  cases isFork <;> decide

def disposal_receipt (plannedThrough receiptAt finalPosition : Nat)
    (planDigest precedingDigest : Nat) : Bool :=
  decide (plannedThrough + 1 = receiptAt ∧ receiptAt = finalPosition ∧ planDigest = precedingDigest)

theorem disposal_plan_before_terminal {plannedThrough receiptAt finalPosition planDigest precedingDigest : Nat}
    (recorded : disposal_receipt plannedThrough receiptAt finalPosition planDigest precedingDigest = true) :
    plannedThrough < receiptAt ∧ receiptAt = finalPosition ∧ planDigest = precedingDigest := by
  simp only [disposal_receipt, decide_eq_true_eq] at recorded
  exact ⟨by omega, recorded.2⟩

end RTDB.Erase.Ledger
