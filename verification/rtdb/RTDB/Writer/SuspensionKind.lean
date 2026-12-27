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
(c) Granted path (`grantedKind`, `scopeAdmits`): a grant without erase rights refuses a submit that erases in any branch,
and any other granted submit's scope is the kind that (a) gives it; the erasure kind is checked against the epoch alone, every other kind also
against the suspension. A capability erases under its write right, a workload grant never; an ungranted scope check
is the write kind.
(d) Parked wake: a submit exchange under the database's own authority refused `rtdb/suspended` at its Serving wake
retries for erasure only when its first submit, its branches lowered by `lower_submit_branches` (as
`lower_data_submit` lowers them), is erase-only by `erasesOnly`, the one function `transact_kind` calls: the wake and
the writer classify erasure alike, so a write never wakes a suspended database and every erasure the writer would
record wakes it, an erase-only alternative with no primary mutation included. A seat held only for erasure answers every
other use with its `rtdb/suspended` refusal, never as not held, so ingress retries it for erasure.
(e) Origin of puts (`effectsCommitBeyondErasure`): a record's puts are erasure-derived only into the tables its own
erase-only submit derives (the change entries of the tables its `EraseVersions` erase and, under a hold, `rtdb.held`
with its index tables); a put of any transaction that is not the erasure kind, or of a record whose request does not
decode, always commits beyond erasure.

Production correspondence (`shells/suspension.json`):
- `writer/src/pipeline/writer.rs` `transact_kind` and `WriteView`'s admission (`transactKind`, `admitsTransact`):
  `transaction admission requires erase only operations` (it calls `erases_only`, `Submit.ErasesOnly`),
  `transaction admission is the write kind`.
- `tx/src/adapter_request.rs` `erases_only` reads both branches (`Submit.allOps`):
  `a suspended transaction checks both operation branches`.
- `writer/src/pipeline/admission.rs` `Admission::check` (`admits`): `suspended writers reject requests that do more than
  erase`.
- `writer/src/pipeline/adapter_submit.rs` `Writes::adapter_writer` (`bindingAdmits`): `an adapter binding admits the
  erasure kind and reads no submit`.
- `writer/src/pipeline/writer.rs` `granted_kind` and `writer/decisions.rs` `require_granted_scope` (`grantedKind`): `every
  possible erasure in a granted transaction requires erase rights before seat classification`, `a serial grant checks the
  scope using its erase rights`. The link area `scope_verdict` binds the refusal to `grant/scope_step.rs` `covered`.
- `writer/src/pipeline/grant.rs` `WriterAdmission::require_scope_for` (`scopeAdmits`): `a suspended scope admits the
  erasure kind on its epoch alone`; `writer/src/pipeline/suspension.rs` `require_scope_in_pool`: `an ungranted scope
  check is the write kind`.
- `adapter-server/src/data/adapter.rs` `submit_grant` (`submitGrant`): `a capability erases under the write right and a workload
  grant never erases`.
- `tx/src/log_entry.rs` `erasure_derived_tables`, `effects_commit_beyond_erasure`,
  `tx_commits_beyond_erasure`: `an erasure's own puts are classified by their origin and a client put never is`.
- `adapter-server/src/data/service.rs` `suspended_submit_purpose` and the Serving-wake retry (`suspendedRetry`): `a suspended
  submit exchange wakes for erasure only on an erase-only first submit`; `typed/src/submit/erase_only.rs` `erases_only`
  (`erasesOnly`), which Verus area `erase_only` proves and link area `erase_only` equates;
  `adapter-server/src/data/service.rs` `suspended_submit_purpose` over `adapter-protocol/src/native.rs` `lower_submit_branches`
  (`submitFrameErasesOnly`, `lowerSubmitBranches`): `the wake and the writer classify erasure by one function`;
  `adapter-server` `lower_data_submit` (`WireSubmit.lowered`): `the writer lowers a submit's branches as the wake lowers
  them`.
- `cell/src/residency.rs` `Tenancies::enter` (link area `entry_step` over `residency/entry_step.rs`) and `cell/src/agent/mover.rs` `Mover::adapter_writer`
  (`enter`): `a suspended database held for erase answers suspended, never NotHere`, `ingress answers a held
  erase-only seat's suspended refusal, never NotHere`.

Regressions: adapter-server
`service::tests::an_erase_only_alternative_with_no_primary_mutation_wakes_a_suspended_database_for_erasure` and
host `tests/flight/adapter.rs`
`erase::while_suspended_an_erase_only_typed_submit_is_recorded_and_a_mixed_or_epoch_bound_one_is_refused_whole` are
the instances of `an_erase_only_alternative_with_no_primary_mutation_wakes_and_records` and
`a_submit_with_no_mutation_in_either_branch_never_wakes`.

Premises: an `Adds` condition adds something (`BoundedAddGroup::new` refuses an empty group), so the condition's adds
are modelled by its kind; `adapter-server` `lower_submit_branches` keeps each mutation's kind and the condition's, and a frame
whose branches it refuses is one that does not decode (`none`); the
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

/-- A typed submit's operation (`adapter_request::Mutation`), by what the classification reads. -/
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

/-- `adapter_request::erases_only(ops, alternative)`, the one classification: the condition adds nothing, there is an
operation in either branch, and every operation of either branch is an erase. `transact_kind`,
`erasure_derived_tables` and the wake (`submitFrameErasesOnly`) all call it. -/
def erasesOnly (ops : List Op) (alternative : Option Alternative) : Bool :=
  let adds := match alternative with
    | some a => a.condition.isAdds
    | none => false
  let every := ops ++ (match alternative with
    | some a => a.onFalse
    | none => [])
  !adds && decide (every ≠ []) && every.all Op.isErase

/-- The submit conjuncts of `transact_kind`: `erases_only` of its two branches. -/
def Submit.ErasesOnly (s : Submit) : Prop :=
  erasesOnly s.ops s.alternative = true

instance submitErasesOnlyDecidable (s : Submit) : Decidable s.ErasesOnly :=
  inferInstanceAs (Decidable (erasesOnly s.ops s.alternative = true))

theorem erases_only_of_submit (s : Submit) :
    erasesOnly s.ops s.alternative = (!s.conditionAdds && decide (s.allOps ≠ []) && s.allOps.all Op.isErase) := by
  rcases s with ⟨ops, _ | a⟩ <;> rfl

/-- A transaction: `submit` is `GuardedWrite::adapter_submit` (`some` iff its operations are exactly one typed submit), and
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

/-- `erases_only` unfolded. Once every operation erases, none adds (`every_erase_adds_nothing`), so the retired
`all_adds` conjunct is the condition's alone. -/
theorem erases_only_iff (s : Submit) :
    s.ErasesOnly ↔ s.conditionAdds = false ∧ s.allOps ≠ [] ∧ ∀ op ∈ s.allOps, op.isErase = true := by
  show erasesOnly s.ops s.alternative = true ↔ _
  rw [erases_only_of_submit]
  cases s.conditionAdds <;> simp [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true]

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
      · rw [ite_eq_right c] at h
        exact absurd h (by decide)
    · rintro ⟨s', h, o', c⟩
      have same : s = s' := Option.some.inj h
      rw [← same] at c
      rw [ite_eq_left (show o = true ∧ s.ErasesOnly from ⟨o', c⟩)]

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
    · rw [ite_eq_left c] at h
      exact absurd rfl h
    · rw [ite_eq_right c]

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

/-- Router maintenance uses the same change for admission and for the retry key. -/
inductive RouterChange where
  | stage | activate | taint | retire
  deriving DecidableEq

def routerTag : RouterChange → UInt8
  | .stage => 0
  | .activate => 1
  | .taint => 2
  | .retire => 3

def routerKind : RouterChange → Kind
  | .stage | .activate => .write
  | .taint | .retire => .erasure

theorem suspended_router_tags (change : RouterChange) :
    admits .suspended (routerKind change) = true ↔ routerTag change = 2 ∨ routerTag change = 3 := by
  cases change <;> decide

theorem a_router_retry_preserves_admission (first retry : RouterChange)
    (same : routerTag first = routerTag retry) :
    routerKind first = routerKind retry := by
  revert same
  cases first <;> cases retry <;> decide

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

/-- `GuardedWrite::uses_erasure`: some branch erases. `native` says so of the effects outside the typed submit. -/
def usesErasure (t : Transact) (native : Bool) : Bool :=
  native || match t.submit with
    | some s => s.allOps.any Op.isErase
    | none => false

theorem an_erasure_uses_erasure (t : Transact) (native : Bool) (erasure : transactKind t = .erasure) :
    usesErasure t native = true := by
  obtain ⟨s, submitted, _, _, nonempty, every⟩ :=
    (a_transaction_is_the_erasure_kind_iff_every_op_erases_nothing_adds_and_no_otherwise t).mp erasure
  obtain ⟨op, present⟩ := List.exists_mem_of_ne_nil s.allOps nonempty
  have some_erases : s.allOps.any Op.isErase = true := List.any_eq_true.mpr ⟨op, present, every op present⟩
  simp [usesErasure, submitted, some_erases]

/-- `granted_kind`: a grant without erase rights refuses a transaction that can erase (`none`). Any other transaction
has the kind of its own operations. -/
def grantedKind (t : Transact) (native erases : Bool) : Option Kind :=
  if usesErasure t native && !erases then none else some (transactKind t)

/-- `WriterAdmission::require_scope_for`: the erasure kind is checked against the epoch alone, every other kind also
against the suspension. -/
def scopeAdmits (epochHolds suspended : Bool) : Kind → Bool
  | .erasure => epochHolds
  | _ => epochHolds && !suspended

/-- The scope check of a granted transaction: a refused one never reaches it. -/
def grantedAdmits (epochHolds suspended : Bool) (t : Transact) (native erases : Bool) : Bool :=
  match grantedKind t native erases with
  | some kind => scopeAdmits epochHolds suspended kind
  | none => false

theorem a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights (t : Transact)
    (native erases epochHolds : Bool) :
    grantedAdmits epochHolds true t native erases = true ↔
      epochHolds = true ∧ erases = true ∧ transactKind t = .erasure := by
  have uses := an_erasure_uses_erasure t native
  unfold grantedAdmits grantedKind scopeAdmits
  cases kind : transactKind t <;> cases used : usesErasure t native <;> cases erases <;> simp_all

/-- A grant without erase rights refuses a transaction that can erase, on a serving database too. -/
theorem a_grant_without_erase_rights_refuses_every_erase (t : Transact) (native : Bool)
    (uses : usesErasure t native = true) : grantedKind t native false = none := by
  simp [grantedKind, uses]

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
theorem a_grant_without_erase_rights_never_passes_a_suspended_scope (t : Transact) (native epochHolds : Bool) :
    grantedAdmits epochHolds true t native false = false := by
  cases passes : grantedAdmits epochHolds true t native false with
  | false => rfl
  | true =>
    have := ((a_granted_erasure_passes_a_suspended_scope_only_under_erase_rights t native false epochHolds).mp passes).2.1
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

/-- A decoded request that erases only: no adding condition, a mutation in either branch, every mutation of either
branch an erase (`a_frame_erases_only_iff_its_lowered_branches_do` ties it to the wake's classification). -/
def WireSubmit.ErasesOnly (r : WireSubmit) : Prop :=
  r.adds = false ∧ r.allMutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true

instance wireErasesOnlyDecidable (r : WireSubmit) : Decidable r.ErasesOnly :=
  inferInstanceAs (Decidable (r.adds = false ∧ r.allMutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true))

def Mutation.lower : Mutation → Op
  | .erase hold => .erase hold
  | .add => .add
  | .other => .other

theorem lowering_keeps_an_erase (m : Mutation) : m.lower.isErase = m.isErase := by
  cases m <;> rfl

def WireAlternative.lower (a : WireAlternative) : Alternative :=
  { condition := if a.adds = true then .adds else .guards, onFalse := a.onFalse.map Mutation.lower }

/-- `lower_submit_branches`: a submit's primary mutations and its alternative, lowered. -/
def lowerSubmitBranches (r : WireSubmit) : List Op × Option Alternative :=
  (r.mutations.map Mutation.lower, r.alternative.map WireAlternative.lower)

/-- `lower_data_submit` lowers its branches through `lower_submit_branches`. -/
def WireSubmit.lowered (r : WireSubmit) : Submit :=
  { ops := (lowerSubmitBranches r).1, alternative := (lowerSubmitBranches r).2 }

/-- The wake's classification in `suspended_submit_purpose`: the decoded frame's branches lowered by
`lower_submit_branches`, classified by `erasesOnly`, the function `transact_kind` calls. `none` is a frame that does
not decode as a `SubmitRequest` or whose branches do not lower. -/
def submitFrameErasesOnly : Option WireSubmit → Bool
  | none => false
  | some r => erasesOnly (lowerSubmitBranches r).1 (lowerSubmitBranches r).2

/-- `the writer lowers a submit's branches as the wake lowers them`. -/
theorem the_writer_lowers_a_submit_s_branches_as_the_wake_lowers_them (r : WireSubmit) :
    (r.lowered.ops, r.lowered.alternative) = lowerSubmitBranches r := rfl

theorem the_wake_classifies_the_lowered_submit (r : WireSubmit) :
    submitFrameErasesOnly (some r) = erasesOnly r.lowered.ops r.lowered.alternative := rfl

/-- `lower_data_submit` under `Transact::adapter`: one typed submit and no otherwise branch. -/
def WireSubmit.lower (r : WireSubmit) : Transact := { submit := some r.lowered, otherwiseEmpty := true }

theorem lowered_ops (r : WireSubmit) : r.lowered.allOps = r.allMutations.map Mutation.lower := by
  rcases r with ⟨ms, _ | a⟩
  · simp [WireSubmit.lowered, lowerSubmitBranches, Submit.allOps, WireSubmit.allMutations]
  · simp [WireSubmit.lowered, lowerSubmitBranches, Submit.allOps, WireSubmit.allMutations, WireAlternative.lower]

theorem lowered_condition (r : WireSubmit) : r.lowered.conditionAdds = r.adds := by
  rcases r with ⟨ms, _ | ⟨b, onFalse⟩⟩
  · rfl
  · cases b <;> rfl

/-- `the wake and the writer classify erasure by one function`: the wake wakes for erasure on a decoded frame exactly
when the writer admits its lowering as the erasure kind. -/
theorem the_wake_and_the_writer_classify_erasure_by_one_function (r : WireSubmit) :
    submitFrameErasesOnly (some r) = true ↔ transactKind r.lower = .erasure := by
  rw [the_wake_classifies_the_lowered_submit]
  show r.lowered.ErasesOnly ↔ _
  rw [the_erasure_kind_is_one_erase_only_submit]
  constructor
  · intro erases
    exact ⟨r.lowered, rfl, rfl, erases⟩
  · rintro ⟨s, submitted, _, erases⟩
    have same : r.lowered = s := Option.some.inj submitted
    subst same
    exact erases

/-- `a submit erases only when it has an operation and every operation of either branch erases`, read on the frame. -/
theorem a_frame_erases_only_iff_its_lowered_branches_do (r : WireSubmit) :
    r.ErasesOnly ↔ submitFrameErasesOnly (some r) = true := by
  rw [the_wake_classifies_the_lowered_submit]
  show _ ↔ r.lowered.ErasesOnly
  rw [erases_only_iff, lowered_condition, lowered_ops]
  constructor
  · rintro ⟨noAdds, nonempty, every⟩
    refine ⟨noAdds, ?_, ?_⟩
    · cases hm : r.allMutations with
      | nil => exact absurd hm nonempty
      | cons m rest => simp
    · intro op present
      obtain ⟨m, mem, rfl⟩ := List.mem_map.mp present
      rw [lowering_keeps_an_erase]
      exact every m mem
  · rintro ⟨noAdds, nonempty, every⟩
    refine ⟨noAdds, ?_, ?_⟩
    · intro empty
      apply nonempty
      simp [empty]
    · intro m mem
      have erased := every m.lower (List.mem_map.mpr ⟨m, mem, rfl⟩)
      rw [lowering_keeps_an_erase] at erased
      exact erased

/-- A frame that erases only lowers to a transaction of the erasure kind. -/
theorem a_frame_that_erases_only_lowers_to_the_erasure_kind (r : WireSubmit) (erases : r.ErasesOnly) :
    transactKind r.lower = .erasure :=
  (the_wake_and_the_writer_classify_erasure_by_one_function r).mp
    ((a_frame_erases_only_iff_its_lowered_branches_do r).mp erases)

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
  · rw [ite_eq_left c] at woken
    unfold suspendedSubmitPurpose at woken
    cases frame with
    | none => simp [submitFrameErasesOnly] at woken
    | some r =>
      by_cases e : submitFrameErasesOnly (some r) = true
      · rw [ite_eq_left e] at woken
        cases woken
        exact ⟨rfl, c.1, c.2, r, rfl, (a_frame_erases_only_iff_its_lowered_branches_do r).mpr e,
          (the_wake_and_the_writer_classify_erasure_by_one_function r).mp e⟩
      · rw [ite_eq_right e] at woken
        cases woken
  · rw [ite_eq_right c] at woken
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

/-- A submit with no primary mutation whose alternative (a guard condition) erases only. -/
def alternativeOnlyFrame : WireSubmit := ⟨[], some ⟨false, [.erase false]⟩⟩

/-- An erase-only alternative with no primary mutation wakes and records: it is the erasure kind at the writer, its
first submit wakes a parked suspended database for erasure, and the suspended writer then records it (the defect
12734b7401 fixed; regressions
`an_erase_only_alternative_with_no_primary_mutation_wakes_a_suspended_database_for_erasure` and `erase::while_suspended_an_erase_only_typed_submit_is_recorded_and_a_mixed_or_epoch_bound_one_is_refused_whole`). -/
theorem an_erase_only_alternative_with_no_primary_mutation_wakes_and_records :
    submitFrameErasesOnly (some alternativeOnlyFrame) = true ∧ transactKind alternativeOnlyFrame.lower = .erasure ∧
      suspendedRetry .submit true (some alternativeOnlyFrame) = some .erasure ∧
      admitsTransact .suspended alternativeOnlyFrame.lower = true := by
  decide

/-- A submit with no mutation in either branch erases nothing, so it never wakes a suspended database. -/
theorem a_submit_with_no_mutation_in_either_branch_never_wakes (route : Route) (ownAuthority : Bool) :
    suspendedRetry route ownAuthority (some ⟨[], some ⟨false, []⟩⟩) = none := by
  apply a_write_never_wakes_a_suspended_database
  decide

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

/-- `EffectKind::commits_beyond_erasure`. -/
def Effect.commitsBeyondErasure : Effect → Bool
  | .erase | .eraseVersions _ | .countGroup => false
  | _ => true

/-- The erased-unit markers, `Index::Changes.of`, and the `rtdb.held` table with its index tables. -/
structure Tables where
  markers : Nat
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
      some (T.markers :: (effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else [])))
    else none

theorem derived_of_some (T : Tables) (s : Submit) (o : Bool) (effects : List Effect) :
    erasureDerivedTables T ⟨some s, o⟩ effects =
      if o = true ∧ s.ErasesOnly then
        some (T.markers :: (effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else [])))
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
    · rw [ite_eq_left c, ite_eq_left c]
      exact ⟨fun _ => rfl, fun _ => rfl⟩
    · rw [ite_eq_right c, ite_eq_right c]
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

/-- Without a hold an erasure derives only unit markers and change entries: `rtdb.held` is never a target. -/
theorem without_a_hold_an_erasure_derives_only_change_entries (T : Tables) (s : Submit) (o : Bool)
    (effects : List Effect) (ds : List Nat) (noHold : s.allOps.any Op.holds = false)
    (derived : erasureDerivedTables T ⟨some s, o⟩ effects = some ds) :
    ds = T.markers :: effects.filterMap (Effect.erasedChanges T) := by
  rw [derived_of_some] at derived
  by_cases c : o = true ∧ s.ErasesOnly
  · rw [ite_eq_left c, noHold] at derived
    simp at derived
    exact derived.symm
  · rw [ite_eq_right c] at derived
    cases derived

/-- The short cut of `tx_commits_beyond_erasure` decides as `effects_commit_beyond_erasure` would. -/
theorem the_short_cut_decides_as_the_full_classification (T : Tables) (request : Option Transact)
    (effects : List Effect) : txCommitsBeyondErasure T request effects = effectsCommitBeyondErasure T request effects := by
  unfold txCommitsBeyondErasure
  by_cases someCommits : effects.any Effect.commitsBeyondErasure = true
  · rw [ite_eq_left someCommits]
  · rw [ite_eq_right someCommits]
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
      grantedAdmits true true eraseOnly false false = false := by
  decide

/-- Mutation: `require_scope_for` checks the erasure kind against the suspension too. -/
def strictScope (epochHolds suspended : Bool) (requested : Kind) : Bool := epochHolds && !suspended

theorem a_strict_scope_blocks_the_right_to_erasure :
    strictScope true true (transactKind eraseOnly) = false ∧
      grantedAdmits true true eraseOnly false true = true := by
  decide

def tables : Tables := ⟨6, fun table => table + 100, [7]⟩

/-- Mutation: `erasure_derived_tables` without its kind conjuncts. -/
def derivedAlways (T : Tables) (t : Transact) (effects : List Effect) : List Nat :=
  match t.submit with
  | none => []
  | some s => T.markers :: (effects.filterMap (Effect.erasedChanges T) ++ (if s.allOps.any Op.holds = true then T.held else []))

def commitsDerivedAlways (T : Tables) (t : Transact) (effects : List Effect) : Bool :=
  effects.any fun e => e.commitsBeyondErasure && !derivedPut (derivedAlways T t effects) e

/-- A mixed submit's client put into an erased table's change entries. -/
def clientPut : List Effect := [.eraseVersions 1, .put 101]

theorem deriving_for_any_submit_lets_a_client_put_through :
    commitsDerivedAlways tables mixed clientPut = false ∧
      effectsCommitBeyondErasure tables (some mixed) clientPut = true := by
  decide

/-- Mutation: `rtdb.held` derived without a hold. -/
def derivedHeldAlways (T : Tables) (t : Transact) (effects : List Effect) : List Nat :=
  ((erasureDerivedTables T t effects).getD []) ++ T.held

def commitsHeldAlways (T : Tables) (t : Transact) (effects : List Effect) : Bool :=
  effects.any fun e => e.commitsBeyondErasure && !derivedPut (derivedHeldAlways T t effects) e

/-- An erase without a hold that puts into `rtdb.held`. -/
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

/-- Mutation: the wake classifies by a predicate of its own that requires a primary mutation (the retired
`submit_frame_erases_only`, `!request.mutations.is_empty()`). It diverges from the writer: an erase-only alternative
with no primary mutation is the erasure kind, yet does not wake a parked suspended database, which refuses an erasure
it would record. -/
def primaryRequiredWake : Option WireSubmit → Bool
  | none => false
  | some r => decide (r.adds = false ∧ r.mutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true)

theorem a_wake_that_requires_a_primary_mutation_diverges_from_the_writer :
    primaryRequiredWake (some alternativeOnlyFrame) = false ∧
      submitFrameErasesOnly (some alternativeOnlyFrame) = true ∧
      transactKind alternativeOnlyFrame.lower = .erasure := by
  decide

end Controls

end RTDB.Writer.SuspensionKind
