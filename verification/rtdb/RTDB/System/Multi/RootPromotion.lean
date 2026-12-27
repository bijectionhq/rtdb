import RTDB.System.Multi.RootPublication
import RTDB.Log.RootObservation

set_option autoImplicit false

namespace RTDB.System.Multi.RootPromotion

open NativePublication RecoveredImage
open _root_.RTDB.Writer.RootLife (RootId observe project coverage_exact)

variable {D : Type}

/-- CollectionRecords::observe_boundary reads one validated predecessor.
Outer none means superseded, inner none means vacant. -/
def scan (n : Nat) : List (Point D) → Option (Point D) → Option (Option (Point D))
  | [], held => some held
  | x :: xs, held =>
    if n < x.1 then none
    else scan n xs (if x.1 = n then held.orElse (fun _ => some x) else held)

/-- The single pass preserves both the old newer-position veto and the
first incumbent lookup, regardless of vector order. -/
theorem scan_exact (n : Nat) (xs : List (Point D)) (held : Option (Point D)) :
    scan n xs held =
      if xs.any (fun x => decide (n < x.1)) then none
      else some (held.orElse fun _ => xs.find? (fun x => x.1 == n)) := by
  induction xs generalizing held with
  | nil => cases held <;> rfl
  | cons x xs ih =>
    by_cases newer : n < x.1
    · simp [scan, newer]
    rw [List.any_cons, show decide (n < x.1) = false from decide_eq_false newer, Bool.false_or]
    by_cases same : x.1 = n <;> cases held <;>
      simp [scan, newer, same, ih, Option.orElse]

/-- On the unique positions enforced by RootRegister::validate, the
incumbent also answers the old full-identity membership query. -/
theorem exact_identity (xs : List (Point D)) (p : Point D)
    (unique : ∀ a ∈ xs, ∀ b ∈ xs, a.1 = b.1 → a = b) :
    xs.find? (fun x => x.1 == p.1) = some p ↔ p ∈ xs := by
  refine ⟨List.mem_of_find?_eq_some, fun mem => ?_⟩
  cases h : xs.find? (fun x => x.1 == p.1) with
  | none => have miss := List.find?_eq_none.mp h p mem; simp at miss
  | some x =>
    exact congrArg some (unique x (List.mem_of_find?_eq_some h) p mem
      (eq_of_beq (List.find?_some (p := fun z : Point D => z.1 == p.1) h)))

noncomputable section

/-- The extra required positions retain the caller's segment bases.
The recorded tag counts changed edits, independent of the writer epoch. -/
def stagedWith (required : List Nat) (s : Tagged D) (epoch n : Nat) (catalog : D) :=
  write s epoch (.hot (n :: required) .absent (some (n, catalog)))

def promotedWith (required : List Nat) (s : Tagged D) (epoch n : Nat) (catalog : D) :=
  write (stagedWith required s epoch n catalog) epoch
    (.hot (n :: required) (.covered (n, catalog)) none)

def staged (s : Tagged D) (epoch n : Nat) (catalog : D) :=
  stagedWith [] s epoch n catalog

def promoted (s : Tagged D) (epoch n : Nat) (catalog : D) :=
  promotedWith [] s epoch n catalog

variable {s : Tagged D} {epoch n : Nat} {catalog : D}

theorem versions (fresh : s.value.epoch ≤ epoch) (n : Nat) (catalog : D) :
    (staged s epoch n catalog).tag = s.tag + 1 ∧
    (promoted s epoch n catalog).tag = s.tag + 2 := by
  simp [staged, promoted, promotedWith, stagedWith, write, cas, Nat.not_lt.mpr fresh,
    Inventory.edit]

theorem stage (required : List Nat) (fresh : s.value.epoch ≤ epoch) (n : Nat) (catalog : D) :
    let t := stagedWith required s epoch n catalog
    cas s s.tag epoch (.hot (n :: required) .absent (some (n, catalog))) = (.applied, t) ∧
    t.tag = s.tag + 1 ∧ t.value.epoch = epoch ∧
    (t.value.roots n).protects catalog ∧
    (t.value.roots n).winner = (s.value.roots n).winner := by
  simp [stagedWith, write, cas, Nat.not_lt.mpr fresh, Inventory.edit, Inventory.hot,
    Inventory.select, Inventory.stage, Inventory.propose, Inventory.add,
    Register.add, Register.protects]

theorem reconcile (required : List Nat) (fresh : s.value.epoch ≤ epoch) (n : Nat) (catalog : D) :
    let t := stagedWith required s epoch n catalog
    let u := promotedWith required s epoch n catalog
    let op := Edit.hot (n :: required) (.covered (n, catalog)) none
    cas t s.tag epoch op = (.conflict, t) ∧
    cas t t.tag epoch op = (.applied, u) ∧ u.tag = t.tag + 1 ∧
    (u.value.roots n).protects catalog ∧
    (u.value.roots n).winner = (s.value.roots n).winner.orElse (fun _ => some catalog) := by
  intro t u op
  obtain ⟨_, tag, tenure, _, prior⟩ := stage required fresh n catalog
  have mismatch : s.tag ≠ t.tag := by rw [show t.tag = s.tag + 1 from tag]; omega
  refine ⟨conflict t _ _ op mismatch, ?_⟩
  change t.value.epoch = epoch at tenure
  change (t.value.roots n).winner = _ at prior
  change cas t t.tag epoch op = (.applied, write t epoch op) ∧
    (write t epoch op).tag = t.tag + 1 ∧
    ((write t epoch op).value.roots n).protects catalog ∧
    ((write t epoch op).value.roots n).winner = _
  simp [write, cas, tenure, op, Inventory.edit, Inventory.hot, Inventory.select,
    Inventory.stage, Inventory.propose, Inventory.add, Register.add, Register.protects, prior]

theorem selected (fresh : s.value.epoch ≤ epoch)
    (free : (s.value.roots n).winner = none) :
    let slot := ((promoted s epoch n catalog).value.roots n)
    slot.protects catalog ∧ slot.winner = some catalog := by
  obtain ⟨_, _, _, held, won⟩ := reconcile [] fresh n catalog
  rw [free] at won
  exact ⟨held, won⟩

/-- The two writes are genuine changes on a fresh output. No increment
is inferred for an idempotent native register call. -/
theorem changed (required : List Nat) (fresh : s.value.epoch ≤ epoch)
    (unused : ¬ (s.value.roots n).protects catalog) (free : (s.value.roots n).winner = none) :
    let t := stagedWith required s epoch n catalog
    let u := promotedWith required s epoch n catalog
    t.value ≠ s.value ∧ u.value ≠ t.value := by
  intro t u
  obtain ⟨_, _, _, held, before⟩ := stage required fresh n catalog
  obtain ⟨_, _, _, _, after⟩ := reconcile required fresh n catalog
  change (t.value.roots n).protects catalog at held
  change (t.value.roots n).winner = _ at before
  change (u.value.roots n).winner = _ at after
  constructor
  · intro same
    rw [same] at held
    exact unused held
  · intro same
    rw [same, before, free] at after
    cases after

/-- A covered competitor on this very predecessor wins first. Retrying
the delayed edit at its original tag conflicts. A fresh projection keeps
that incumbent and protects the losing output without selecting it. -/
theorem race (required : List Nat) (fresh : s.value.epoch ≤ epoch)
    (free : (s.value.roots n).winner = none) (other : D) (distinct : other ≠ catalog) :
    let t := stagedWith required s epoch n catalog
    let rival := write t epoch (.add (n, other) true)
    let op := Edit.hot (n :: required) (.covered (n, catalog)) none
    let retry := (write rival epoch op).value.roots n
    cas rival t.tag epoch op = (.conflict, rival) ∧
      retry.protects catalog ∧ retry.winner = some other ∧ retry.winner ≠ some catalog := by
  intro t rival op retry
  obtain ⟨_, _, e, _, prior⟩ := stage required fresh n catalog
  change t.value.epoch = epoch at e
  change (t.value.roots n).winner = _ at prior
  have tag : rival.tag = t.tag + 1 := by simp [rival, write, cas, e]
  have tenure : rival.value.epoch = epoch := by simp [rival, write, cas, e, Inventory.edit]
  have incumbent : (rival.value.roots n).winner = some other := by
    simp [rival, write, cas, e, Inventory.edit, Inventory.add, Register.add, prior, free]
  refine ⟨conflict rival _ _ op (by omega), ?_⟩
  simp [retry, op, write, cas, tenure, Inventory.edit, Inventory.hot, Inventory.select,
    Inventory.propose, Inventory.stage, Inventory.add, Register.add, Register.protects,
    incumbent, distinct]

/-- Admission of the second edit from the publication actually referenced
by coverage. Neither an unarmed job nor a delayed older reference suffices. -/
def ready (id target : RootId) (pub ref pos : Nat) (jobs : List Job) : Bool :=
  covered jobs && project (observe id ⟨some pub, none, none⟩ (.cover target ref pos))

theorem ready_iff (id target : RootId) (pub ref pos : Nat) (jobs : List Job) :
    ready id target pub ref pos jobs = true ↔
      covered jobs = true ∧ id.through < pub ∧ id = target ∧ pub = ref ∧ ref < pos := by
  rw [ready, Bool.and_eq_true, coverage_exact]

/-- A missing acknowledgement leaves two possible durable states. This
attempt takes the actual register at the compare point, independently of
the version read when preparing the edit. A rejected cover sends no CAS. -/
def attempt (digest : D → Nat) (required : List Nat) (current : Tagged D) (expected epoch : Nat)
    (id target : RootId) (pub ref pos : Nat) (jobs : List Job) (catalog : D) :=
  if digest catalog = id.digest ∧ ready id target pub ref pos jobs = true then
    some (cas current expected epoch
      (.hot (id.through :: required) (.covered (id.through, catalog)) none))
  else none

theorem wrong_catalog (digest : D → Nat) (required : List Nat) (current : Tagged D)
    (expected epoch : Nat) (id target : RootId) (pub ref pos : Nat) (jobs : List Job)
    (catalog : D) (wrong : digest catalog ≠ id.digest) :
    attempt digest required current expected epoch id target pub ref pos jobs catalog = none := by
  simp [attempt, wrong]

theorem commit (digest : D → Nat) (required : List Nat) (fresh : s.value.epoch ≤ epoch)
    (id : RootId) (pub pos : Nat) (jobs : List Job) (catalog : D)
    (named : digest catalog = id.digest)
    (ordered : id.through < pub) (later : pub < pos) (armed : covered jobs = true)
    (free : (s.value.roots id.through).winner = none) :
    let t := stagedWith required s epoch id.through catalog
    let u := promotedWith required s epoch id.through catalog
    let send := fun tag ref => attempt digest required t tag epoch id id pub ref pos jobs catalog
    (t.value.roots id.through).protects catalog ∧
    (t.value.roots id.through).winner = none ∧
    send s.tag pub = some (.conflict, t) ∧
    send t.tag pub = some (.applied, u) ∧
    (u.value.roots id.through).protects catalog ∧
    (u.value.roots id.through).winner = some catalog ∧
    (∀ ref, pub ≠ ref → send t.tag ref = none) ∧
    attempt digest required t t.tag epoch id id pub pub pos (.owed :: jobs) catalog = none := by
  intro t u send
  obtain ⟨_, _, _, pending, prior⟩ := stage required fresh id.through catalog
  obtain ⟨stale, applied, _, held, won⟩ := reconcile required fresh id.through catalog
  rw [free] at won
  have ok := (ready_iff id id pub pub pos jobs).mpr ⟨armed, ordered, rfl, rfl, later⟩
  refine ⟨pending, prior.trans free, ?_, ?_, held, won, ?_, ?_⟩
  · unfold send attempt
    rw [ite_eq_left (And.intro named ok)]
    exact congrArg some stale
  · unfold send attempt
    rw [ite_eq_left (And.intro named ok)]
    exact congrArg some applied
  · intro ref different
    have no := mt (ready_iff id id pub ref pos jobs).mp (fun h => different h.2.2.2.1)
    simp [send, attempt, no]
  · simp [attempt, ready, covered]

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootPolicy RootRef RootWitness Transfer barrier receiver)
open RTDB.Log.RootObservation (Scope)

/-- The register read used for transfer is the projection after two
changed edits. A completed upload does not select the pending slot.
The resolver still has to bind this exact catalog to the stored request. -/
theorem transfer {Db H V : Type} [DecidableEq Db] [DecidableEq H]
    {policy : RootPolicy Db H} {hash : V → H} {noRoot : H}
    {candidate : RootWitness Db H} {obj : Object Db H V}
    (required : List Nat) (fresh : s.value.epoch ≤ epoch)
    (unused : ¬ (s.value.roots n).protects catalog) (free : (s.value.roots n).winner = none)
    (scope : Scope Db) (resolve : Scope Db → D → Option (RootRef Db H))
    (store : RootRef Db H → Option (Object Db H V)) (keys : List (RootRef Db H))
    (pending : List (RootRef Db H × Object Db H V))
    (database : candidate.ref.db = scope.db) (cut : candidate.ref.through = n)
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch) :
    let t := stagedWith required s epoch n catalog
    let u := promotedWith required s epoch n catalog
    let pre := { scope with generation := t.tag, epoch := epoch, through := n }
    let post := { pre with generation := u.tag }
    let durable := barrier store candidate.ref obj [] [] pending
    let disk := fun expected actual slot =>
      receiver (RTDB.Log.RootObservation.observe expected actual slot resolve candidate.ref)
        durable keys
    t.value ≠ s.value ∧ u.value ≠ t.value ∧
    (¬ Transfer (disk pre pre (t.value.roots n).winner) policy hash noRoot candidate obj) ∧
    (¬ Transfer (disk post pre (u.value.roots n).winner) policy hash noRoot candidate obj) ∧
    (Transfer (disk post post (u.value.roots n).winner) policy hash noRoot candidate obj ↔
      resolve post catalog = some candidate.ref ∧ candidate.ref ∈ keys) := by
  intro t u pre post durable disk
  obtain ⟨_, _, _, _, before⟩ := stage required fresh n catalog
  obtain ⟨_, _, tag, _, after⟩ := reconcile required fresh n catalog
  have absent : (t.value.roots n).winner = none := before.trans free
  rw [free] at after
  have won : (u.value.roots n).winner = some catalog := after
  have generation : post = { pre with generation := pre.generation + 1 } := by
    unfold post
    rw [show u.tag = pre.generation + 1 from tag]
  obtain ⟨first, second⟩ := changed required fresh unused free
  refine ⟨first, second, ?_⟩
  rw [absent, won, generation]
  exact RTDB.Log.RootObservation.crash pre (some catalog) resolve store keys pending
    database cut completed

end
end RTDB.System.Multi.RootPromotion
