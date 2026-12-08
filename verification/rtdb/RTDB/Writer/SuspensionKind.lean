import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
Pass E: suspension admission keyed on the request kind (pass E §141; design-partner rulings 2026-12-08, eg-s8
erase-suspended and erase-gaps). A suspension never blocks the right to erasure, and never records or wakes for a write.

(a) Classification (`transactKind`): a transaction is the erasure kind iff it is one typed submit with an operation,
every operation of either branch an erase, a condition that adds nothing, and no otherwise branch; every other
transaction, a mixed submit, an empty one and a native erase included, is the write kind. There is no client flag.
(b) Admission: a suspended writer admits exactly the erasure kind, so it records a transaction iff (a) makes it erasure.
An adapter binding reads no submit and asks the erasure kind, so it binds on a suspended database; each submit it
carries is then admitted by its own kind.
(c) Granted path (`grantedKind`, `scopeAdmits`): a granted submit's scope is the erasure kind only when (a) makes it
erasure and the grant carries erase rights; the erasure kind is checked against the epoch alone, every other kind also
against the suspension. A capability erases under its write right, a workload grant never; an ungranted scope check
is the write kind.
(d) Parked wake: a submit exchange under the database's own authority refused `rtdb/suspended` at its Serving wake
retries for erasure only when its first submit frame erases only, and such a frame lowers to the erasure kind of (a),
so a write never wakes a suspended database. A seat held only for erasure answers every other use with its
`rtdb/suspended` refusal, never as not held, so ingress retries it for erasure.
(e) Origin of puts (`effectsCommitBeyondErasure`): a record's puts are erasure-derived only into the tables its own
erase-only submit derives (the change entries of the tables its `EraseVersions` erase and, under a hold, `sys.held`
with its index tables); a put of any transaction that is not the erasure kind, or of a record whose request does not
decode, always commits beyond erasure.

Production correspondence (`shells/suspension.json`):
- `writer/src/multi/writer.rs` `transact_kind` and `WriteView`'s admission (`transactKind`, `admitsTransact`):
  `transaction admission requires erase only operations`, `transaction admission is the write kind`.
- `tx/src/adapter_request.rs` `Submit::{all_ops, all_adds}` (`Submit.allOps`, the add conjuncts):
  `a suspended transaction checks both operation branches`.
- `writer/src/multi/admission.rs` `Admission::check` (`admits`): `suspended writers reject requests that do more than
  erase`.
- `writer/src/multi/adapter_submit.rs` `Writes::adapter_writer` (`bindingAdmits`): `an adapter binding admits the
  erasure kind and reads no submit`.
- `writer/src/multi/writer.rs` `granted_kind`, `require_granted_scope` and `writer/src/multi/shard/sharded.rs`
  `shard_adapter` (`grantedKind`): `a granted erasure passes a suspended scope only under erase rights`, `a granted
  shard erasure passes a suspended scope only under erase rights`.
- `writer/src/multi/grant.rs` `WriterAdmission::require_scope_for` (`scopeAdmits`): `a suspended scope admits the
  erasure kind on its epoch alone`; `writer/src/multi/suspension.rs` `require_scope_in_pool`: `an ungranted scope
  check is the write kind`.
- `data-api/src/adapter.rs` `submit_grant` (`submitGrant`): `a capability erases under the write right and a workload
  grant never erases`.
- `tx/src/log_entry.rs` `effect_commits_beyond_erasure`, `erasure_derived_tables`, `effects_commit_beyond_erasure`,
  `tx_commits_beyond_erasure`: `an erasure's own puts are classified by their origin and a client put never is`.
- `data-api/src/adapter.rs` `suspended_submit_purpose` and the Serving-wake retry (`suspendedRetry`): `a suspended
  submit exchange wakes for erasure only on an erase-only first submit`; `cell-api/src/protocol/flight.rs`
  `submit_frame_erases_only` (`submitFrameErasesOnly`): `a submit frame erases only when every mutation of either
  branch erases`.
- `cell/src/agent/residency.rs` `Tenancies::enter` and `cell/src/agent/mover.rs` `Mover::adapter_writer`
  (`enter`): `a suspended database held for erase answers suspended, never NotHere`, `ingress answers a held
  erase-only seat's suspended refusal, never NotHere`.

Premises: an `Adds` condition adds something (`BoundedAddGroup::new` refuses an empty group), so the condition's adds
are modelled by its kind; `cell-api` `lower_data_submit` keeps each mutation's kind and the condition's (`lower`); the
record backstop applies `effectsCommitBeyondErasure` to the record's decoded canonical request (`RTDB.Writer.Suspension`
models the record predicate abstractly).
-/

namespace RTDB.Writer.SuspensionKind

/-! ## (a) The request kind of a transaction -/

/-- `rtdb_tx::request::RequestKind`. -/
inductive Kind where
  | write
  | source
  | erasure
  | publication
  deriving DecidableEq

/-- A typed submit's operation (`adapter_request::Op`), by what the classification reads. -/
inductive Op where
  | erase (hold : Bool)
  | add
  | other
  deriving DecidableEq

def Op.isErase : Op → Bool
  | .erase _ => true
  | _ => false

def Op.isAdd : Op → Bool
  | .add => true
  | _ => false

/-- Whether an erase carries a hold. -/
def Op.holds : Op → Bool
  | .erase hold => hold
  | _ => false

inductive Condition where
  | guards
  | adds
  deriving DecidableEq

def Condition.isAdds : Condition → Bool
  | .adds => true
  | .guards => false

structure Alternative where
  condition : Condition
  onFalse : List Op

structure Submit where
  ops : List Op
  alternative : Option Alternative

/-- `Submit::all_ops`: the operations of both branches. -/
def Submit.allOps (s : Submit) : List Op :=
  s.ops ++ (match s.alternative with
    | some a => a.onFalse
    | none => [])

/-- Whether the alternative's condition adds. -/
def Submit.conditionAdds (s : Submit) : Bool :=
  match s.alternative with
  | some a => a.condition.isAdds
  | none => false

/-- The submit conjuncts of `transact_kind`: `all_adds` is empty (the condition adds nothing and no operation of either
branch is an add), `all_ops` is not, and every operation of either branch is an erase. -/
def Submit.ErasesOnly (s : Submit) : Prop :=
  s.conditionAdds = false ∧ (∀ op ∈ s.allOps, op.isAdd = false) ∧ s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true

instance submitErasesOnlyDecidable (s : Submit) : Decidable s.ErasesOnly :=
  inferInstanceAs (Decidable (s.conditionAdds = false ∧ (∀ op ∈ s.allOps, op.isAdd = false) ∧ s.allOps ≠ [] ∧
    ∀ op ∈ s.allOps, op.isErase = true))

/-- A transaction: `submit` is `Transact::adapter_submit` (`some` iff its operations are exactly one typed submit), and
`otherwiseEmpty` is `otherwise.is_empty()`. -/
structure Transact where
  submit : Option Submit
  otherwiseEmpty : Bool

/-- `transact_kind`. -/
def transactKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s => if t.otherwiseEmpty = true ∧ s.ErasesOnly then .erasure else .write

theorem kind_of_some (s : Submit) (o : Bool) :
    transactKind ⟨some s, o⟩ = if o = true ∧ s.ErasesOnly then .erasure else .write := rfl

theorem every_erase_adds_nothing (op : Op) (erases : op.isErase = true) : op.isAdd = false := by
  cases op with
  | erase hold => rfl
  | add => exact absurd erases (by decide)
  | other => exact absurd erases (by decide)

/-- Once every operation erases, `all_adds` is empty exactly when the condition adds nothing. -/
theorem erases_only_iff (s : Submit) :
    s.ErasesOnly ↔ s.conditionAdds = false ∧ s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true := by
  constructor
  · rintro ⟨noCondition, _, nonempty, every⟩
    exact ⟨noCondition, nonempty, every⟩
  · rintro ⟨noCondition, nonempty, every⟩
    exact ⟨noCondition, fun op present => every_erase_adds_nothing op (every op present), nonempty, every⟩

theorem the_erasure_kind_is_one_erase_only_submit (t : Transact) :
    transactKind t = .erasure ↔ ∃ s, t.submit = some s ∧ t.otherwiseEmpty = true ∧ s.ErasesOnly := by
  rcases t with ⟨_ | s, o⟩
  · constructor
    · intro h
      simp [transactKind] at h
    · rintro ⟨s, h, _⟩
      simp at h
  · rw [kind_of_some]
    constructor
    · intro h
      by_cases c : o = true ∧ s.ErasesOnly
      · exact ⟨s, rfl, c.1, c.2⟩
      · rw [if_neg c] at h
        exact absurd h (by decide)
    · rintro ⟨s', h, o', c⟩
      have same : s = s' := Option.some.inj h
      rw [← same] at c
      rw [if_pos (show o = true ∧ s.ErasesOnly from ⟨o', c⟩)]

/-- The classification law: a transaction is the erasure kind iff it is one typed submit, every operation of either
branch erases (and there is one), its alternative's condition adds nothing, and it has no otherwise branch. -/
theorem a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise (t : Transact) :
    transactKind t = .erasure ↔ ∃ s, t.submit = some s ∧ t.otherwiseEmpty = true ∧ s.conditionAdds = false ∧
      s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true := by
  rw [the_erasure_kind_is_one_erase_only_submit]
  constructor
  · rintro ⟨s, h, o, c⟩
    exact ⟨s, h, o, (erases_only_iff s).mp c⟩
  · rintro ⟨s, h, o, c⟩
    exact ⟨s, h, o, (erases_only_iff s).mpr c⟩

/-- There is no third answer: a transaction that is not the erasure kind is the write kind. -/
theorem kind_is_write_unless_erasure (t : Transact) (h : transactKind t ≠ .erasure) : transactKind t = .write := by
  rcases t with ⟨_ | s, o⟩
  · rfl
  · rw [kind_of_some] at h ⊢
    by_cases c : o = true ∧ s.ErasesOnly
    · rw [if_pos c] at h
      exact absurd rfl h
    · rw [if_neg c]

theorem an_op_that_is_no_erase_in_either_branch_makes_a_write (t : Transact) (s : Submit) (op : Op)
    (submitted : t.submit = some s) (present : op ∈ s.allOps) (writes : op.isErase = false) :
    transactKind t = .write := by
  apply kind_is_write_unless_erasure
  intro erasure
  obtain ⟨s', same, _, _, _, every⟩ :=
    (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise t).mp erasure
  rw [submitted] at same
  cases same
  have erased := every op present
  rw [writes] at erased
  exact absurd erased (by decide)

theorem an_alternative_op_is_an_op_of_the_submit (s : Submit) (a : Alternative) (op : Op)
    (alt : s.alternative = some a) (present : op ∈ a.onFalse) : op ∈ s.allOps := by
  simp [Submit.allOps, alt, present]

/-- `a suspended transaction checks both operation branches`: a non-erase in the alternative makes a write. -/
theorem a_suspended_transaction_checks_both_operation_branches (t : Transact) (s : Submit) (a : Alternative)
    (op : Op) (submitted : t.submit = some s) (alt : s.alternative = some a) (present : op ∈ a.onFalse)
    (writes : op.isErase = false) : transactKind t = .write :=
  an_op_that_is_no_erase_in_either_branch_makes_a_write t s op submitted
    (an_alternative_op_is_an_op_of_the_submit s a op alt present) writes

theorem a_condition_that_adds_makes_a_write (t : Transact) (s : Submit)
    (submitted : t.submit = some s) (adds : s.conditionAdds = true) : transactKind t = .write := by
  apply kind_is_write_unless_erasure
  intro erasure
  obtain ⟨s', same, _, noCondition, _⟩ :=
    (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise t).mp erasure
  rw [submitted] at same
  cases same
  rw [adds] at noCondition
  exact absurd noCondition (by decide)

theorem an_otherwise_branch_makes_a_write (t : Transact) (hasOtherwise : t.otherwiseEmpty = false) :
    transactKind t = .write := by
  apply kind_is_write_unless_erasure
  intro erasure
  obtain ⟨_, _, o, _⟩ := (the_erasure_kind_is_one_erase_only_submit t).mp erasure
  rw [hasOtherwise] at o
  exact absurd o (by decide)

theorem an_empty_submit_is_a_write (t : Transact) (s : Submit) (submitted : t.submit = some s)
    (empty : s.allOps = []) : transactKind t = .write := by
  apply kind_is_write_unless_erasure
  intro erasure
  obtain ⟨s', same, _, _, nonempty, _⟩ :=
    (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise t).mp erasure
  rw [submitted] at same
  cases same
  exact nonempty empty

/-- A native transaction, a native erase included (it goes through the erasure request), is the write kind. -/
theorem a_transaction_that_is_no_typed_submit_is_a_write (t : Transact) (native : t.submit = none) :
    transactKind t = .write := by
  rcases t with ⟨_ | s, o⟩
  · rfl
  · simp at native

/-! ## (b) Admission on a suspended database -/

/-- `WriterAdmission`, as `Admission::check` reads it. -/
inductive Admission where
  | serving
  | suspended
  deriving DecidableEq

/-- `Admission::check`: a suspension refuses every kind but the erasure kind. -/
def admits : Admission → Kind → Bool
  | .serving, _ => true
  | .suspended, .erasure => true
  | .suspended, _ => false

theorem a_suspension_admits_exactly_the_erasure_kind (requested : Kind) :
    admits .suspended requested = true ↔ requested = .erasure := by
  cases requested <;> decide

theorem a_serving_database_admits_every_kind (requested : Kind) : admits .serving requested = true := rfl

/-- `WriteView`'s admission of a transaction, at the kind its own decoded operations make it. -/
def admitsTransact (state : Admission) (t : Transact) : Bool := admits state (transactKind t)

theorem a_suspended_writer_records_exactly_the_erase_only_submits (t : Transact) :
    admitsTransact .suspended t = true ↔ ∃ s, t.submit = some s ∧ t.otherwiseEmpty = true ∧
      s.conditionAdds = false ∧ s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true :=
  (a_suspension_admits_exactly_the_erasure_kind (transactKind t)).trans
    (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise t)

/-- `Writes::adapter_writer`: the binding precedes every submit it carries, reads none of them and asks the erasure
kind. -/
def bindingAdmits (state : Admission) : Bool := admits state .erasure

theorem an_adapter_binding_admits_the_erasure_kind_and_reads_no_submit (state : Admission) :
    bindingAdmits state = true := by
  cases state <;> rfl

/-- A suspended database binds an exchange, and a write it carries is still refused at its own admission. -/
theorem a_write_through_a_bound_exchange_is_still_refused (t : Transact) (write : transactKind t = .write) :
    bindingAdmits .suspended = true ∧ admitsTransact .suspended t = false := by
  refine ⟨rfl, ?_⟩
  have kindOf : admitsTransact .suspended t = admits .suspended .write := by
    unfold admitsTransact
    rw [write]
  exact kindOf.trans rfl

/-! ## (c) The granted path -/

/-- `granted_kind`: the erasure kind only for a transaction that is erasure by its own operations under a grant that
erases. -/
def grantedKind (t : Transact) (erases : Bool) : Kind :=
  if transactKind t = .erasure ∧ erases = true then .erasure else .write

/-- `WriterAdmission::require_scope_for`: the erasure kind is checked against the epoch alone, every other kind also
against the suspension. -/
def scopeAdmits (epochHolds suspended : Bool) : Kind → Bool
  | .erasure => epochHolds
  | _ => epochHolds && !suspended

theorem a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights (t : Transact) (erases epochHolds : Bool) :
    scopeAdmits epochHolds true (grantedKind t erases) = true ↔
      epochHolds = true ∧ erases = true ∧ transactKind t = .erasure := by
  unfold grantedKind
  by_cases c : transactKind t = .erasure ∧ erases = true
  · rw [if_pos c]
    show epochHolds = true ↔ _
    exact ⟨fun h => ⟨h, c.2, c.1⟩, fun h => h.1⟩
  · rw [if_neg c]
    show (epochHolds && !true) = true ↔ _
    constructor
    · intro h
      cases epochHolds <;> exact absurd h (by decide)
    · intro h
      exact (c ⟨h.2.2, h.2.1⟩).elim

theorem every_kind_is_checked_against_its_epoch (suspended : Bool) (requested : Kind) :
    scopeAdmits false suspended requested = false := by
  cases requested <;> rfl

theorem an_unsuspended_scope_admits_every_kind_on_its_epoch (requested : Kind) :
    scopeAdmits true false requested = true := by
  cases requested <;> rfl

/-- `require_scope_in_pool`: an ungranted scope check is the write kind, refused while suspended. -/
theorem an_ungranted_scope_check_is_the_write_kind (epochHolds : Bool) :
    scopeAdmits epochHolds true .write = false := by
  cases epochHolds <;> rfl

/-- A grant without erase rights (a workload grant, and the serving submit at N > 1, which asks with none) never
passes a suspended scope. -/
theorem a_grant_without_erase_rights_never_passes_a_suspended_scope (t : Transact) (epochHolds : Bool) :
    scopeAdmits epochHolds true (grantedKind t false) = false := by
  cases passes : scopeAdmits epochHolds true (grantedKind t false) with
  | false => rfl
  | true =>
    have := ((a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights t false epochHolds).mp passes).2.1
    exact absurd this (by decide)

/-- The principal of a granted submit: `capabilityWrites` is `Some(rights contains Right::Write)` for a capability. -/
structure Principal where
  capabilityWrites : Option Bool
  workload : Bool

/-- `submit_grant`, its `erases` field: a capability before a workload grant. -/
def submitGrant (p : Principal) : Option Bool :=
  match p.capabilityWrites with
  | some writes => some writes
  | none => if p.workload = true then some false else none

theorem a_capability_erases_under_the_write_right (writes workload : Bool) :
    submitGrant ⟨some writes, workload⟩ = some writes := rfl

theorem a_workload_grant_never_erases : submitGrant ⟨none, true⟩ = some false := rfl

theorem an_ungranted_principal_carries_no_grant : submitGrant ⟨none, false⟩ = none := rfl

/-! ## (d) The parked wake -/

/-- A wire mutation (`proto::mutation::Op`; a missing op is `other`). -/
inductive Mutation where
  | erase (hold : Bool)
  | add
  | other
  deriving DecidableEq

def Mutation.isErase : Mutation → Bool
  | .erase _ => true
  | _ => false

structure WireAlternative where
  /-- The condition is `Condition::Adds`. -/
  adds : Bool
  onFalse : List Mutation

/-- A decoded `SubmitRequest`. -/
structure WireSubmit where
  mutations : List Mutation
  alternative : Option WireAlternative

def WireSubmit.adds (r : WireSubmit) : Bool :=
  match r.alternative with
  | some a => a.adds
  | none => false

def WireSubmit.allMutations (r : WireSubmit) : List Mutation :=
  r.mutations ++ (match r.alternative with
    | some a => a.onFalse
    | none => [])

/-- `submit_frame_erases_only` on a decoded request: no adding condition, a mutation, every mutation of either branch
an erase. -/
def WireSubmit.ErasesOnly (r : WireSubmit) : Prop :=
  r.adds = false ∧ r.mutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true

instance wireErasesOnlyDecidable (r : WireSubmit) : Decidable r.ErasesOnly :=
  inferInstanceAs (Decidable (r.adds = false ∧ r.mutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true))

/-- `submit_frame_erases_only`; `none` is a frame that does not decode as a `SubmitRequest`. -/
def submitFrameErasesOnly : Option WireSubmit → Bool
  | none => false
  | some r => decide r.ErasesOnly

def Mutation.lower : Mutation → Op
  | .erase hold => .erase hold
  | .add => .add
  | .other => .other

theorem lowering_keeps_an_erase (m : Mutation) : m.lower.isErase = m.isErase := by
  cases m <;> rfl

def WireAlternative.lower (a : WireAlternative) : Alternative :=
  { condition := if a.adds = true then .adds else .guards, onFalse := a.onFalse.map Mutation.lower }

def WireSubmit.lowered (r : WireSubmit) : Submit :=
  { ops := r.mutations.map Mutation.lower, alternative := r.alternative.map WireAlternative.lower }

/-- `lower_data_submit` under `Transact::adapter`: one typed submit and no otherwise branch. -/
def WireSubmit.lower (r : WireSubmit) : Transact := { submit := some r.lowered, otherwiseEmpty := true }

theorem lowered_ops (r : WireSubmit) : r.lowered.allOps = r.allMutations.map Mutation.lower := by
  rcases r with ⟨ms, _ | a⟩
  · simp [WireSubmit.lowered, Submit.allOps, WireSubmit.allMutations]
  · simp [WireSubmit.lowered, Submit.allOps, WireSubmit.allMutations, WireAlternative.lower]

theorem lowered_condition (r : WireSubmit) : r.lowered.conditionAdds = r.adds := by
  rcases r with ⟨ms, _ | ⟨b, onFalse⟩⟩
  · rfl
  · cases b <;> rfl

/-- A frame that erases only lowers to a transaction of the erasure kind. -/
theorem a_frame_that_erases_only_lowers_to_the_erasure_kind (r : WireSubmit) (erasesOnly : r.ErasesOnly) :
    transactKind r.lower = .erasure := by
  obtain ⟨noAdds, nonempty, every⟩ := erasesOnly
  apply (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise r.lower).mpr
  refine ⟨r.lowered, rfl, rfl, ?_, ?_, ?_⟩
  · rw [lowered_condition]
    exact noAdds
  · rw [lowered_ops]
    cases hm : r.mutations with
    | nil => exact absurd hm nonempty
    | cons m rest => simp [WireSubmit.allMutations, hm]
  · rw [lowered_ops]
    intro op present
    obtain ⟨m, mem, rfl⟩ := List.mem_map.mp present
    rw [lowering_keeps_an_erase]
    exact every m mem

inductive Purpose where
  | serving
  | erasure
  deriving DecidableEq

/-- `suspended_submit_purpose`. -/
def suspendedSubmitPurpose (frame : Option WireSubmit) : Option Purpose :=
  if submitFrameErasesOnly frame = true then some .erasure else none

inductive Route where
  | submit
  | erase
  | hold
  deriving DecidableEq

/-- The retry pool ingress makes after its Serving wake was refused `rtdb/suspended`: only a submit exchange under the
database's own authority (no writer epoch) retries, at the purpose its first submit frame makes it; `none` keeps the
refusal. -/
def suspendedRetry (route : Route) (ownAuthority : Bool) (frame : Option WireSubmit) : Option Purpose :=
  if route = .submit ∧ ownAuthority = true then suspendedSubmitPurpose frame else none

theorem a_suspended_submit_exchange_wakes_for_erasure_only_on_an_erase_only_first_submit (route : Route)
    (ownAuthority : Bool) (frame : Option WireSubmit) (purpose : Purpose)
    (woken : suspendedRetry route ownAuthority frame = some purpose) :
    purpose = .erasure ∧ route = .submit ∧ ownAuthority = true ∧
      ∃ r, frame = some r ∧ r.ErasesOnly ∧ transactKind r.lower = .erasure := by
  unfold suspendedRetry at woken
  by_cases c : route = .submit ∧ ownAuthority = true
  · rw [if_pos c] at woken
    unfold suspendedSubmitPurpose at woken
    cases frame with
    | none => simp [submitFrameErasesOnly] at woken
    | some r =>
      by_cases e : r.ErasesOnly
      · simp [submitFrameErasesOnly, e] at woken
        subst woken
        exact ⟨rfl, c.1, c.2, r, rfl, e, a_frame_that_erases_only_lowers_to_the_erasure_kind r e⟩
      · simp [submitFrameErasesOnly, e] at woken
  · rw [if_neg c] at woken
    simp at woken

/-- A first submit that is not the erasure kind never wakes a suspended database: the refusal stands. -/
theorem a_write_never_wakes_a_suspended_database (route : Route) (ownAuthority : Bool) (r : WireSubmit)
    (write : transactKind r.lower ≠ .erasure) : suspendedRetry route ownAuthority (some r) = none := by
  cases woken : suspendedRetry route ownAuthority (some r) with
  | none => rfl
  | some purpose =>
    obtain ⟨_, _, _, r', same, _, erasure⟩ :=
      a_suspended_submit_exchange_wakes_for_erasure_only_on_an_erase_only_first_submit _ _ _ _ woken
    cases same
    exact absurd erasure write

theorem a_frame_that_does_not_decode_never_wakes (route : Route) (ownAuthority : Bool) :
    suspendedRetry route ownAuthority none = none := by
  simp [suspendedRetry, suspendedSubmitPurpose, submitFrameErasesOnly]

/-- The kind of use asked of a held seat (`WakeKind`). -/
inductive WakeKind where
  | demand
  | takeover
  | erasure
  deriving DecidableEq

inductive Entered where
  | notHeld
  | refused
  | entered
  deriving DecidableEq

/-- `Tenancies::enter`: a seat held only for erasure answers its `rtdb/suspended` refusal to every other kind of use,
before the handoff and usage checks that answer not held. -/
def enter (held eraseOnly handedOff : Bool) (wake : WakeKind) : Entered :=
  if held = false then .notHeld
  else if eraseOnly = true ∧ wake ≠ .erasure then .refused
  else if handedOff = true then .notHeld
  else .entered

theorem a_held_erase_only_seat_answers_suspended_never_not_held (handedOff : Bool) (wake : WakeKind)
    (other : wake ≠ .erasure) : enter true true handedOff wake = .refused := by
  simp [enter, other]

theorem a_held_erase_only_seat_serves_the_erasure_retry : enter true true false .erasure = .entered := by
  decide

/-! ## (e) Puts classified by their origin -/

/-- A record effect (`Effect`); `erase` stands for `Erase`, `EraseIid` and `EraseScope`. Tables are opaque. -/
inductive Effect where
  | erase
  | eraseVersions (table : Nat)
  | countGroup
  | put (table : Nat)
  | delete
  | metadata
  | place
  | deletePlaced
  | censusIndex
  deriving DecidableEq

/-- `effect_commits_beyond_erasure`. -/
def Effect.commitsBeyondErasure : Effect → Bool
  | .erase | .eraseVersions _ | .countGroup => false
  | _ => true

/-- `Index::Changes.of` and the `sys.held` table with its index tables. -/
structure Tables where
  changesOf : Nat → Nat
  held : List Nat

def Effect.erasedChanges (T : Tables) : Effect → Option Nat
  | .eraseVersions table => some (T.changesOf table)
  | _ => none

/-- `erasure_derived_tables`: `none` unless the request is the erasure kind (the same conjuncts as `transact_kind`). -/
def erasureDerivedTables (T : Tables) (t : Transact) (effects : List Effect) : Option (List Nat) :=
  match t.submit with
  | none => none
  | some s =>
    if t.otherwiseEmpty = true ∧ s.ErasesOnly then
      some (effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else []))
    else none

theorem derived_of_some (T : Tables) (s : Submit) (o : Bool) (effects : List Effect) :
    erasureDerivedTables T ⟨some s, o⟩ effects =
      if o = true ∧ s.ErasesOnly then
        some (effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else []))
      else none := rfl

/-- The derived tables, `unwrap_or_default` over a request that may not decode. -/
def derivedOf (T : Tables) (request : Option Transact) (effects : List Effect) : List Nat :=
  (request.bind fun t => erasureDerivedTables T t effects).getD []

theorem derived_of_request (T : Tables) (t : Transact) (effects : List Effect) :
    derivedOf T (some t) effects = (erasureDerivedTables T t effects).getD [] := rfl

def derivedPut (derived : List Nat) : Effect → Bool
  | .put table => decide (table ∈ derived)
  | _ => false

/-- `effects_commit_beyond_erasure`. -/
def effectsCommitBeyondErasure (T : Tables) (request : Option Transact) (effects : List Effect) : Bool :=
  effects.any fun e => e.commitsBeyondErasure && !derivedPut (derivedOf T request effects) e

/-- `tx_commits_beyond_erasure`: the request is decoded only when an effect would otherwise commit. -/
def txCommitsBeyondErasure (T : Tables) (request : Option Transact) (effects : List Effect) : Bool :=
  if effects.any Effect.commitsBeyondErasure = true then effectsCommitBeyondErasure T request effects else false

/-- Derived tables exist exactly for a transaction of the erasure kind. -/
theorem an_erasure_derives_tables_iff_it_is_the_erasure_kind (T : Tables) (t : Transact) (effects : List Effect) :
    (erasureDerivedTables T t effects).isSome = true ↔ transactKind t = .erasure := by
  rcases t with ⟨_ | s, o⟩
  · simp [erasureDerivedTables, transactKind]
  · rw [derived_of_some, kind_of_some]
    by_cases c : o = true ∧ s.ErasesOnly
    · rw [if_pos c, if_pos c]
      exact ⟨fun _ => rfl, fun _ => rfl⟩
    · rw [if_neg c, if_neg c]
      exact ⟨fun h => absurd h (by decide), fun h => absurd h (by decide)⟩

theorem nothing_is_derived_for_a_write (T : Tables) (t : Transact) (effects : List Effect)
    (write : transactKind t ≠ .erasure) : erasureDerivedTables T t effects = none := by
  cases derived : erasureDerivedTables T t effects with
  | none => rfl
  | some ds =>
    have := (an_erasure_derives_tables_iff_it_is_the_erasure_kind T t effects).mp (by simp [derived])
    exact absurd this write

/-- A client's put is never erasure-derived: a put of a record whose request is not the erasure kind, or does not
decode, commits beyond erasure. -/
theorem a_client_put_always_commits_beyond_erasure (T : Tables) (request : Option Transact) (effects : List Effect)
    (table : Nat) (client : ∀ t, request = some t → transactKind t ≠ .erasure) (put : Effect.put table ∈ effects) :
    effectsCommitBeyondErasure T request effects = true := by
  have none_derived : derivedOf T request effects = [] := by
    cases request with
    | none => rfl
    | some t =>
      simp [derived_of_request, nothing_is_derived_for_a_write T t effects (client t rfl)]
  unfold effectsCommitBeyondErasure
  rw [none_derived]
  exact List.any_eq_true.mpr ⟨.put table, put, by simp [Effect.commitsBeyondErasure, derivedPut]⟩

/-- Even an erasure's put commits unless it lands in a table the erasure derives. -/
theorem a_put_outside_the_derived_tables_commits (T : Tables) (t : Transact) (effects : List Effect) (table : Nat)
    (put : Effect.put table ∈ effects) (outside : table ∉ derivedOf T (some t) effects) :
    effectsCommitBeyondErasure T (some t) effects = true := by
  unfold effectsCommitBeyondErasure
  exact List.any_eq_true.mpr ⟨.put table, put, by simp [Effect.commitsBeyondErasure, derivedPut, outside]⟩

/-- An erasure whose effects commit nothing but puts into its own derived tables leaves a suspension unbroken. -/
theorem an_erasure_s_own_puts_leave_a_suspension_unbroken (T : Tables) (t : Transact) (effects : List Effect)
    (ds : List Nat) (derived : erasureDerivedTables T t effects = some ds)
    (own : ∀ e ∈ effects, e.commitsBeyondErasure = true → ∃ table, e = .put table ∧ table ∈ ds) :
    effectsCommitBeyondErasure T (some t) effects = false := by
  unfold effectsCommitBeyondErasure
  rw [derived_of_request, derived, Option.getD_some]
  apply List.any_eq_false.mpr
  intro e present commits
  have split : e.commitsBeyondErasure = true ∧ (!derivedPut ds e) = true := by
    have both := commits
    simp only [Bool.and_eq_true] at both
    exact both
  obtain ⟨table, rfl, inside⟩ := own e present split.1
  have putDerived : derivedPut ds (.put table) = true := by
    simp [derivedPut, inside]
  have kept := split.2
  rw [putDerived] at kept
  exact absurd kept (by decide)

/-- Without a hold an erasure derives only change entries: `sys.held` is never a target. -/
theorem without_a_hold_an_erasure_derives_only_change_entries (T : Tables) (s : Submit) (o : Bool)
    (effects : List Effect) (ds : List Nat) (noHold : s.allOps.any Op.holds = false)
    (derived : erasureDerivedTables T ⟨some s, o⟩ effects = some ds) :
    ds = effects.filterMap (Effect.erasedChanges T) := by
  rw [derived_of_some] at derived
  by_cases c : o = true ∧ s.ErasesOnly
  · rw [if_pos c, noHold] at derived
    simp at derived
    exact derived.symm
  · rw [if_neg c] at derived
    cases derived

/-- The short cut of `tx_commits_beyond_erasure` decides as `effects_commit_beyond_erasure` would. -/
theorem the_short_cut_decides_as_the_full_classification (T : Tables) (request : Option Transact)
    (effects : List Effect) : txCommitsBeyondErasure T request effects = effectsCommitBeyondErasure T request effects := by
  unfold txCommitsBeyondErasure
  by_cases someCommits : effects.any Effect.commitsBeyondErasure = true
  · rw [if_pos someCommits]
  · rw [if_neg someCommits]
    symm
    unfold effectsCommitBeyondErasure
    apply List.any_eq_false.mpr
    intro e present commits
    have split : e.commitsBeyondErasure = true ∧ (!derivedPut (derivedOf T request effects) e) = true := by
      have both := commits
      simp only [Bool.and_eq_true] at both
      exact both
    exact someCommits (List.any_eq_true.mpr ⟨e, present, split.1⟩)

/-! ## Controls

Each control is the source with one conjunct ablated; the theorem exhibits the law it breaks. -/

namespace Controls

def eraseOnly : Transact := ⟨some ⟨[.erase false], none⟩, true⟩
def eraseThenWrite : Transact := ⟨some ⟨[.erase false], some ⟨.guards, [.other]⟩⟩, true⟩
def eraseUnderAdds : Transact := ⟨some ⟨[.erase false], some ⟨.adds, [.erase false]⟩⟩, true⟩
def emptySubmit : Transact := ⟨some ⟨[], none⟩, true⟩
def eraseWithOtherwise : Transact := ⟨some ⟨[.erase false], none⟩, false⟩
def mixed : Transact := ⟨some ⟨[.erase false, .other], none⟩, true⟩

/-- Mutation: `all_ops` read as the primary branch only. -/
def primaryOnlyKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s => if t.otherwiseEmpty = true ∧ s.ops ≠ [] ∧ ∀ op ∈ s.ops, op.isErase = true then .erasure else .write

theorem checking_only_the_primary_branch_records_a_write_while_suspended :
    primaryOnlyKind eraseThenWrite = .erasure ∧ transactKind eraseThenWrite = .write := by
  decide

/-- Mutation: the `all_adds` conjunct dropped. -/
def ignoringAddsKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s => if t.otherwiseEmpty = true ∧ s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true then .erasure else .write

theorem ignoring_an_adding_condition_records_a_write_while_suspended :
    ignoringAddsKind eraseUnderAdds = .erasure ∧ transactKind eraseUnderAdds = .write := by
  decide

/-- Mutation: the `all_ops().next().is_some()` conjunct dropped. -/
def emptyAllowedKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s =>
    if t.otherwiseEmpty = true ∧ s.conditionAdds = false ∧ ∀ op ∈ s.allOps, op.isErase = true then .erasure else .write

theorem dropping_the_nonempty_conjunct_makes_an_empty_submit_erasure :
    emptyAllowedKind emptySubmit = .erasure ∧ transactKind emptySubmit = .write := by
  decide

/-- Mutation: the `otherwise.is_empty()` conjunct dropped. -/
def ignoringOtherwiseKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s => if s.ErasesOnly then .erasure else .write

theorem ignoring_the_otherwise_branch_records_its_writes_while_suspended :
    ignoringOtherwiseKind eraseWithOtherwise = .erasure ∧ transactKind eraseWithOtherwise = .write := by
  decide

/-- Mutation: any erase instead of every operation an erase. -/
def anyEraseKind (t : Transact) : Kind :=
  match t.submit with
  | none => .write
  | some s => if t.otherwiseEmpty = true ∧ s.allOps.any Op.isErase = true then .erasure else .write

theorem an_erase_beside_a_write_is_recorded_whole_under_any :
    anyEraseKind mixed = .erasure ∧ transactKind mixed = .write := by
  decide

/-- Mutation: `granted_kind` without the erase-rights guard. -/
def grantedIgnoringRights (t : Transact) (erases : Bool) : Kind := transactKind t

theorem a_grant_without_erase_rights_passes_a_suspended_scope_when_rights_are_ignored :
    scopeAdmits true true (grantedIgnoringRights eraseOnly false) = true ∧
      scopeAdmits true true (grantedKind eraseOnly false) = false := by
  decide

/-- Mutation: `require_scope_for` checks the erasure kind against the suspension too. -/
def strictScope (epochHolds suspended : Bool) (requested : Kind) : Bool := epochHolds && !suspended

theorem a_strict_scope_blocks_the_right_to_erasure :
    strictScope true true (grantedKind eraseOnly true) = false ∧
      scopeAdmits true true (grantedKind eraseOnly true) = true := by
  decide

def tables : Tables := ⟨fun table => table + 100, [7]⟩

/-- Mutation: `erasure_derived_tables` without its kind conjuncts. -/
def derivedAlways (T : Tables) (t : Transact) (effects : List Effect) : List Nat :=
  match t.submit with
  | none => []
  | some s => effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else [])

def commitsDerivedAlways (T : Tables) (t : Transact) (effects : List Effect) : Bool :=
  effects.any fun e => e.commitsBeyondErasure && !derivedPut (derivedAlways T t effects) e

/-- A mixed submit's client put into an erased table's change entries. -/
def clientPut : List Effect := [.eraseVersions 1, .put 101]

theorem deriving_for_any_submit_lets_a_client_put_through :
    commitsDerivedAlways tables mixed clientPut = false ∧
      effectsCommitBeyondErasure tables (some mixed) clientPut = true := by
  decide

/-- Mutation: `sys.held` derived without a hold. -/
def derivedHeldAlways (T : Tables) (t : Transact) (effects : List Effect) : List Nat :=
  ((erasureDerivedTables T t effects).getD []) ++ T.held

def commitsHeldAlways (T : Tables) (t : Transact) (effects : List Effect) : Bool :=
  effects.any fun e => e.commitsBeyondErasure && !derivedPut (derivedHeldAlways T t effects) e

/-- An erase without a hold that puts into `sys.held`. -/
def heldPut : List Effect := [.eraseVersions 1, .put 7]

theorem deriving_held_copies_without_a_hold_lets_a_held_put_through :
    commitsHeldAlways tables eraseOnly heldPut = false ∧
      effectsCommitBeyondErasure tables (some eraseOnly) heldPut = true := by
  decide

/-- Mutation: ingress wakes for erasure on any decoded first submit. -/
def wakeOnAnySubmit (frame : Option WireSubmit) : Option Purpose := frame.map fun _ => .erasure

def writeFrame : WireSubmit := ⟨[.other], none⟩

theorem waking_on_any_submit_wakes_for_a_write :
    wakeOnAnySubmit (some writeFrame) = some .erasure ∧ suspendedSubmitPurpose (some writeFrame) = none ∧
      transactKind writeFrame.lower = .write := by
  decide

/-- Mutation: a held erase-only seat answers a non-erase use as not held (the defect 203134d4b0 fixed). -/
def enterNotHeld (held eraseOnly handedOff : Bool) (wake : WakeKind) : Entered :=
  if held = false ∨ (eraseOnly = true ∧ wake ≠ .erasure) then .notHeld
  else if handedOff = true then .notHeld
  else .entered

theorem an_erase_only_seat_that_answers_not_held_loses_the_suspended_refusal :
    enterNotHeld true true false .demand = .notHeld ∧ enter true true false .demand = .refused := by
  decide

/-- The wire rule is stricter than `transact_kind`: a submit with no primary mutation and an erase-only alternative is
the erasure kind, yet its frame does not wake a parked suspended database (it is refused `rtdb/suspended`). -/
def alternativeOnlyFrame : WireSubmit := ⟨[], some ⟨false, [.erase false]⟩⟩

theorem an_erasure_with_no_primary_mutation_does_not_wake :
    submitFrameErasesOnly (some alternativeOnlyFrame) = false ∧ transactKind alternativeOnlyFrame.lower = .erasure := by
  decide

end Controls

end RTDB.Writer.SuspensionKind
