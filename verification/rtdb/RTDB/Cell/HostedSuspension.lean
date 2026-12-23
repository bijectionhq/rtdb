import Std

set_option linter.unusedVariables false

/-!
Who suspends, reads the suspension of, resumes, restores and drops a database of a hosted cell.

A Drop and a Restore run only over a suspension, so a customer's service has to suspend its databases, and a suspension stops
every commit. So these verbs need the Recover right, a member of the database's audience, and a grant that covers the
database.

A caller resumes only what its own order froze, so no other hosted caller lets the database commit while legal holds are read.
It restores under the freeze of any hosted caller, because the service that freezes a database and reads its holds need not be
the one that restores it. It does neither under the freeze of an operator or of Control. Once a Drop was judged over a
suspension, or Control relies on it for a rebuild, no hosted caller ends it. A freeze alone is not enough for that: a hold that
is found after it, or a Drop that is refused, must leave the caller able to resume.

Production correspondence:
- `Caller.recover`: `BoundLifecycle::admit` with `access_step::lifecycle_admits` (Verus area `lifecycle_access`).
  `Caller.grant`: the coverage of the leaf, `none` for the whole cell. `covers`: `AdmittedCapability::covers_database`, which
  compares the id and the birth key. `Caller.member`: the first delegated key or the account.
- `Database.birth`: the id with the birth key. `Database.name`: what the name register resolves to it, which no rule reads.
- `Database.audience`: the audience that the birth recorded (`RTDB.Cell.FixedAudience`). A database that the cell does not
  know is `none`, and one that is not attached has nobody in its audience.
- `call`: the arms of `LifecycleApi::dispatch` in `adapter-server/src/cell/lifecycle/hosted.rs`, where `require_reach` comes
  before every read of the database.
- `Suspension.beganBy` and `byCell`: `SuspensionId.began_by`, written by the act that suspends. `reliedOn`:
  `Service::Suspended.relied_on`, written by `PoolHeads::rely_for_drop` and by Control's freeze (`restore_step::relies`).
- `Database.resumed`: `Service::Serving.resumed`, the suspension that the last Resume ended, kept until the next suspension or
  restore. `answers`: `restore_step::resume_answers`, which also compares the cut and so only refuses more. A Resume that broke
  off is finished or withdrawn before the act reads the head (`LifecycleActs::settle_or_withdraw`, Verus area
  `pending_resume`), so no pending state is modelled. A Suspend that withdraws one takes its suspension over, which no
  law here states. A withdrawn one and an erase leave retired epochs at or above the
  suspended one, and then a Suspend that names one of those is told of the suspension. The own key of a Resume is no part of `Call.resume`: the laws hold for each.
- `lifts` and `undoes`: `restore_step::admit_resume` and `restore_step::admit_restore` (Verus area `restore_step`). The second
  also compares the fence, the database and the hold decision, which only refuse more.
- `judged` in `Call.drop`: every other check of `PoolHeads::judge_drop`, above all that the hold decision names the fence of
  the suspension that stands.
- `learns`: `receipt_step::outsider_step` (Verus area `receipt_step`).
- A `Caller.operator` is the configured operator of the cell, who presents no capability.

That the principal of a caller is fixed by its first delegated key and account is `lifecycle_principal`, whose hash is an
input here. The lost answer and the exact repeat are answered from the receipt (`RTDB.Cell.Receipts`). A Drop runs under the
suspension of anybody, because a legal hold is the means to stop a deletion, and a freeze is not.
-/

namespace RTDB.Cell.HostedSuspension

structure Suspension where
  epoch : Nat
  retryKey : Nat
  beganBy : Nat
  /-- An operator or Control began it. -/
  byCell : Bool
  reliedOn : Bool
  deriving DecidableEq, Repr

structure Caller where
  operator : Bool
  recover : Bool
  /-- `none` covers the cell, and `some birth` that database alone. -/
  grant : Option Nat
  member : Nat
  principal : Nat
  deriving DecidableEq, Repr

structure Database where
  birth : Nat
  name : Nat
  audience : List Nat
  /-- The highest epoch that a resume or a restore retired. -/
  retired : Nat
  suspension : Option Suspension
  /-- What the last resume ended, while nothing suspended or restored the database since. -/
  resumed : Option Suspension
  deriving DecidableEq, Repr

inductive Call where
  | suspend (epoch retryKey : Nat)
  | read
  | resume (epoch retryKey : Nat)
  | restore (epoch retryKey : Nat)
  | drop (epoch : Nat) (judged : Bool)
  deriving DecidableEq, Repr

inductive Answer where
  | forbidden
  | gone
  | suspended (standing : Suspension)
  | running
  | noDecision
  | resumed
  /-- An earlier resume ended the named suspension, and its receipt answers. -/
  | alreadyResumed
  | restored
  | ordered
  | stale
  deriving DecidableEq, Repr

def covers (grant : Option Nat) (birth : Nat) : Bool :=
  match grant with
  | none => true
  | some covered => covered == birth

/-- The gate of the verbs. `none` is a database that the cell does not know. -/
def admitted (c : Caller) (db : Option Database) : Bool :=
  c.operator || (c.recover && match db with
    | some held => held.audience.contains c.member && covers c.grant held.birth
    | none => false)

def lifts (c : Caller) (epoch retryKey : Nat) (standing : Suspension) : Bool :=
  (epoch == standing.epoch && retryKey == standing.retryKey)
    && (c.operator || ((!standing.byCell && !standing.reliedOn) && c.principal == standing.beganBy))

def undoes (c : Caller) (epoch retryKey : Nat) (standing : Suspension) : Bool :=
  (epoch == standing.epoch && retryKey == standing.retryKey)
    && (c.operator || (!standing.byCell && !standing.reliedOn))

/-- Whether the finished resume of `db` answers an order under any key. -/
def answers (c : Caller) (epoch retryKey : Nat) (db : Database) : Bool :=
  match db.resumed with
  | some ended => lifts c epoch retryKey { ended with reliedOn := false }
  | none => false

/-- What a resume learns from a database that is not suspended. -/
def repeated (c : Caller) (epoch retryKey : Nat) (db : Database) : Answer :=
  if answers c epoch retryKey db = true then .alreadyResumed else .noDecision

@[simp] theorem repeated_lifts_nothing (c : Caller) (epoch retryKey : Nat) (db : Database) :
    repeated c epoch retryKey db ≠ .resumed := by
  by_cases same : answers c epoch retryKey db = true <;> simp [repeated, same]

/-- What an admitted call does. -/
def act (c : Caller) (db : Database) : Call → Answer × Database
  | .suspend epoch retryKey =>
      match db.suspension with
      | some standing => if epoch ≤ db.retired then (.gone, db) else (.suspended standing, db)
      | none =>
          if epoch ≤ db.retired then (.gone, db)
          else (.suspended ⟨epoch, retryKey, c.principal, c.operator, false⟩,
            { db with suspension := some ⟨epoch, retryKey, c.principal, c.operator, false⟩, resumed := none })
  | .read =>
      match db.suspension with
      | some standing => (.suspended standing, db)
      | none => (.running, db)
  | .resume epoch retryKey =>
      match db.suspension with
      | some standing =>
          if lifts c epoch retryKey standing = true then
            (.resumed, { db with suspension := none, retired := max db.retired standing.epoch, resumed := some standing })
          else if epoch ≤ db.retired then (.gone, db) else (.suspended standing, db)
      | none => (repeated c epoch retryKey db, db)
  | .restore epoch retryKey =>
      match db.suspension with
      | some standing =>
          if undoes c epoch retryKey standing = true then
            (.restored, { db with suspension := none, retired := max db.retired standing.epoch, resumed := none })
          else (.suspended standing, db)
      | none => (.stale, db)
  | .drop epoch judged =>
      match db.suspension with
      | some standing =>
          if (epoch == standing.epoch && judged) = true then
            (.ordered, { db with suspension := some { standing with reliedOn := true } })
          else (.stale, db)
      | none => (.stale, db)

def call (c : Caller) (db : Option Database) (asked : Call) : Answer × Option Database :=
  if admitted c db = true then
    match db with
    | some held => ((act c held asked).1, some (act c held asked).2)
    | none => (.gone, none)
  else (.forbidden, db)

/-- Control finds a suspension when it rebuilds a fence, and relies on it from then on. -/
def rebuild (db : Database) : Database :=
  { db with suspension := db.suspension.map fun standing => { standing with reliedOn := true } }

/-- A hosted caller gets another answer than Forbidden only with Recover, in the audience and under a grant that covers the
birth. -/
theorem only_recover_in_the_audience (c : Caller) (db : Option Database) (asked : Call) (hosted : c.operator = false)
    (answered : (call c db asked).1 ≠ .forbidden) :
    c.recover = true ∧ ∃ held, db = some held ∧ held.audience.contains c.member = true
      ∧ covers c.grant held.birth = true := by
  by_cases gate : admitted c db = true
  · cases db with
    | none => simp [admitted, hosted] at gate
    | some held =>
        simp only [admitted, hosted, Bool.false_or, Bool.and_eq_true] at gate
        exact ⟨gate.1, held, rfl, gate.2.1, gate.2.2⟩
  · exact absurd (by simp [call, gate]) answered

/-- A caller outside the audience, or with a grant for another database, gets one answer, whether the database exists, is
stopped or runs, and changes nothing. -/
theorem outsiders_learn_nothing (c : Caller) (db : Option Database) (asked : Call) (hosted : c.operator = false)
    (outside : ∀ held, db = some held → (held.audience.contains c.member && covers c.grant held.birth) = false) :
    call c db asked = (.forbidden, db) := by
  have closed : admitted c db = false := by
    cases db with
    | none => simp [admitted, hosted]
    | some held =>
        have absent := outside held rfl
        simp only [admitted, hosted, absent, Bool.and_false, Bool.or_self]
  simp [call, closed]

/-- A grant for one database is refused on every other, also on a later one that took its name. -/
theorem a_grant_for_one_database_is_refused_on_another (c : Caller) (held : Database) (asked : Call) (covered : Nat)
    (hosted : c.operator = false) (grant : c.grant = some covered) (other : covered ≠ held.birth) :
    call c (some held) asked = (.forbidden, some held) := by
  apply outsiders_learn_nothing c (some held) asked hosted
  intro same equal
  cases equal
  simp [covers, grant, other]

/-- A hosted caller resumes a database only from the suspension that its own order began, by its epoch and its key, and while
nothing relies on it. -/
theorem a_resume_is_the_beginners (c : Caller) (held : Database) (epoch retryKey : Nat) (hosted : c.operator = false)
    (resumed : (call c (some held) (.resume epoch retryKey)).1 = .resumed) :
    held.suspension = some ⟨epoch, retryKey, c.principal, false, false⟩ := by
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, ite_true] at resumed
    cases stands : held.suspension with
    | none => simp [act, stands] at resumed
    | some standing =>
        by_cases may : lifts c epoch retryKey standing = true
        · simp only [lifts, hosted, Bool.false_or, Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq] at may
          obtain ⟨⟨sameEpoch, sameKey⟩, ⟨hostedFreeze, free⟩, samePrincipal⟩ := may
          cases standing
          simp_all
        · by_cases old : epoch ≤ held.retired <;> simp [act, stands, may, old] at resumed
  · simp [call, gate] at resumed

/-- A hosted caller's restore undoes commits only under the suspension that it names, which a hosted caller began and nothing
relies on. -/
theorem a_restore_is_under_a_hosted_freeze (c : Caller) (held : Database) (epoch retryKey : Nat)
    (hosted : c.operator = false) (restored : (call c (some held) (.restore epoch retryKey)).1 = .restored) :
    ∃ began, held.suspension = some ⟨epoch, retryKey, began, false, false⟩ := by
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, ite_true] at restored
    cases stands : held.suspension with
    | none => simp [act, stands] at restored
    | some standing =>
        by_cases may : undoes c epoch retryKey standing = true
        · simp only [undoes, hosted, Bool.false_or, Bool.and_eq_true, Bool.not_eq_true', beq_iff_eq] at may
          obtain ⟨⟨sameEpoch, sameKey⟩, hostedFreeze, free⟩ := may
          refine ⟨standing.beganBy, ?_⟩
          cases standing
          simp_all
        · simp [act, stands, may] at restored
  · simp [call, gate] at restored

/-- A freeze of an operator or of Control, and one that an act relies on, stands after every call of a hosted caller. -/
theorem a_freeze_that_matters_stands (c : Caller) (held : Database) (standing : Suspension) (asked : Call)
    (hosted : c.operator = false) (stands : held.suspension = some standing)
    (matters : standing.byCell = true ∨ standing.reliedOn = true) :
    ∃ after, (call c (some held) asked).2 = some after ∧ after.suspension.isSome = true := by
  by_cases gate : admitted c (some held) = true
  · refine ⟨(act c held asked).2, by simp [call, gate], ?_⟩
    have noLift : ∀ epoch retryKey, lifts c epoch retryKey standing = false := by
      intro epoch retryKey
      cases matters with
      | inl cell => simp [lifts, hosted, cell]
      | inr relied => simp [lifts, hosted, relied]
    have noUndo : ∀ epoch retryKey, undoes c epoch retryKey standing = false := by
      intro epoch retryKey
      cases matters with
      | inl cell => simp [undoes, hosted, cell]
      | inr relied => simp [undoes, hosted, relied]
    cases asked with
    | suspend epoch retryKey => by_cases old : epoch ≤ held.retired <;> simp [act, stands, old]
    | read => simp [act, stands]
    | resume epoch retryKey => by_cases old : epoch ≤ held.retired <;> simp [act, stands, noLift, old]
    | restore epoch retryKey => simp [act, stands, noUndo]
    | drop epoch judged =>
        by_cases same : (epoch == standing.epoch && judged) = true <;> simp [act, stands, same]
  · exact ⟨held, by simp [call, gate], by simp [stands]⟩

/-- A caller that finds a legal hold after its own freeze gives the database back. -/
theorem a_freeze_without_a_drop_is_given_back (c : Caller) (held : Database) (epoch retryKey : Nat)
    (gate : admitted c (some held) = true)
    (stands : held.suspension = some ⟨epoch, retryKey, c.principal, false, false⟩) :
    (call c (some held) (.resume epoch retryKey)).1 = .resumed := by
  simp [call, gate, act, stands, lifts]

/-- A resume that already took place answers every later order of its caller, and the order changes nothing. -/
theorem a_finished_resume_answers_again (c : Caller) (held : Database) (epoch retryKey : Nat) (relied : Bool)
    (gate : admitted c (some held) = true) (serves : held.suspension = none)
    (ended : held.resumed = some ⟨epoch, retryKey, c.principal, false, relied⟩) :
    call c (some held) (.resume epoch retryKey) = (.alreadyResumed, some held) := by
  simp [call, gate, act, serves, repeated, answers, ended, lifts]

/-- So a caller that never got the answer to its resume gets it from a second order, whatever became of the first key. -/
theorem a_lost_answer_is_told_again (c : Caller) (held : Database) (epoch retryKey : Nat)
    (gate : admitted c (some held) = true)
    (stands : held.suspension = some ⟨epoch, retryKey, c.principal, false, false⟩) :
    ∃ after, call c (some held) (.resume epoch retryKey) = (.resumed, some after)
      ∧ call c (some after) (.resume epoch retryKey) = (.alreadyResumed, some after) := by
  refine ⟨{ held with
    suspension := none, retired := max held.retired epoch,
    resumed := some ⟨epoch, retryKey, c.principal, false, false⟩ }, ?_, ?_⟩
  · simp [call, gate, act, stands, lifts]
  · exact a_finished_resume_answers_again c _ epoch retryKey false gate rfl rfl

/-- A resume that names another suspension than the one that stands changes nothing, whoever orders it. -/
theorem a_later_suspension_stands (c : Caller) (held : Database) (standing : Suspension) (epoch retryKey : Nat)
    (stands : held.suspension = some standing)
    (other : (epoch == standing.epoch && retryKey == standing.retryKey) = false) :
    (call c (some held) (.resume epoch retryKey)).2 = some held := by
  have closed : lifts c epoch retryKey standing = false := by simp only [lifts, other, Bool.false_and]
  by_cases gate : admitted c (some held) = true
  · by_cases old : epoch ≤ held.retired <;> simp [call, gate, act, stands, closed, old]
  · simp [call, gate]

/-- So does one whose Drop was refused: the refusal changes nothing. -/
theorem a_refused_drop_leaves_the_resume (c : Caller) (held : Database) (epoch : Nat) (judged : Bool)
    (refused : (call c (some held) (.drop epoch judged)).1 ≠ .ordered) :
    (call c (some held) (.drop epoch judged)).2 = some held := by
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, ite_true] at refused ⊢
    cases stands : held.suspension with
    | none => simp [act, stands]
    | some standing =>
        by_cases same : (epoch == standing.epoch && judged) = true
        · exact absurd (by simp [act, stands, same]) refused
        · simp [act, stands, same]
  · simp [call, gate]

/-- Once a Drop is ordered over the suspension, no hosted caller resumes the database. -/
theorem an_ordered_drop_is_not_resumed (c d : Caller) (held after : Database) (epoch other retryKey : Nat) (judged : Bool)
    (hosted : d.operator = false) (ordered : (call c (some held) (.drop epoch judged)).1 = .ordered)
    (left_ : (call c (some held) (.drop epoch judged)).2 = some after) :
    (call d (some after) (.resume other retryKey)).1 ≠ .resumed := by
  intro resumed
  have free := a_resume_is_the_beginners d after other retryKey hosted resumed
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, ite_true] at ordered left_
    cases stands : held.suspension with
    | none => simp [act, stands] at ordered
    | some standing =>
        by_cases same : (epoch == standing.epoch && judged) = true
        · simp only [act, stands, same, ite_true, Option.some.injEq] at left_
          rw [← left_] at free
          simp at free
        · simp [act, stands, same] at ordered
  · simp [call, gate] at ordered

/-- Nor once Control relies on it for a rebuild. -/
theorem a_rebuild_is_not_delayed (c : Caller) (held : Database) (epoch retryKey : Nat) (hosted : c.operator = false) :
    (call c (some (rebuild held)) (.resume epoch retryKey)).1 ≠ .resumed := by
  intro resumed
  have free := a_resume_is_the_beginners c (rebuild held) epoch retryKey hosted resumed
  cases stands : held.suspension <;> simp [rebuild, stands] at free

/-! ## What a refusal says of an earlier attempt -/

/-- One retry key in one pool. `acted`: an order under it was admitted, which writes its receipt. `kept`: that receipt is
still there. -/
structure Key where
  issued : Nat
  acted : Bool
  kept : Bool
  deriving DecidableEq, Repr

/-- A receipt is deleted only once the watermark has passed its key. -/
def honest (watermark : Nat) (key : Key) : Prop :=
  key.acted = true → key.kept = true ∨ key.issued ≤ watermark

inductive Learns where
  | replay
  | expired
  | never
  deriving DecidableEq, Repr

def learns (watermark : Nat) (key : Key) : Learns :=
  if key.kept = true then .replay else if key.issued ≤ watermark then .expired else .never

/-- `never` is answered Forbidden, and then the order did nothing under this key. -/
theorem never_means_that_nothing_was_done (watermark : Nat) (key : Key) (kept : honest watermark key)
    (told : learns watermark key = .never) : key.acted = false := by
  cases did : key.acted with
  | false => rfl
  | true =>
      cases kept did with
      | inl held => simp [learns, held] at told
      | inr old =>
          by_cases held : key.kept = true
          · simp [learns, held] at told
          · simp [learns, held, old] at told

/-! ## Controls

Each is a rule with one part left out, and the law that it breaks. -/

namespace Controls

def member : Caller := ⟨false, true, none, 1, 11⟩
def frozenByOperator : Database := ⟨100, 7, [1], 0, some ⟨5, 9, 77, true, false⟩, none⟩
def frozenByMember : Database := ⟨100, 7, [1], 0, some ⟨5, 9, 11, false, false⟩, none⟩

/-- The right without the audience: a stranger stops another tenant's database. -/
def admittedByRightAlone (c : Caller) (_ : Option Database) : Bool := c.operator || c.recover

theorem a_right_without_the_audience_admits_a_stranger :
    admittedByRightAlone ⟨false, true, none, 2, 22⟩ (some ⟨100, 7, [1], 0, none, none⟩) = true
      ∧ admitted ⟨false, true, none, 2, 22⟩ (some ⟨100, 7, [1], 0, none, none⟩) = false := by decide

/-- A grant compared by the name that it resolved at first: it reaches the later database that took the name. -/
def coversByName (name : Nat) (held : Database) : Bool := name == held.name

theorem a_grant_by_name_reaches_a_later_database :
    coversByName 7 ⟨200, 7, [1], 0, none, none⟩ = true
      ∧ admitted ⟨false, true, some 100, 1, 11⟩ (some ⟨200, 7, [1], 0, none, none⟩) = false
      ∧ admitted ⟨false, true, some 100, 1, 11⟩ (some ⟨100, 7, [1], 0, none, none⟩) = true := by decide

/-- The epoch and the key alone, which `read` tells every member: a member lifts the operator's freeze. -/
def liftsByName (epoch retryKey : Nat) (standing : Suspension) : Bool :=
  epoch == standing.epoch && retryKey == standing.retryKey

theorem a_name_without_its_beginner_lifts_the_operators_freeze :
    liftsByName 5 9 ⟨5, 9, 77, true, false⟩ = true
      ∧ (call member (some frozenByOperator) (.resume 5 9)).2 = some frozenByOperator
      ∧ (call member (some frozenByOperator) (.restore 5 9)).2 = some frozenByOperator := by decide

/-- The rule of the resume used for the restore: the service that did not freeze the database itself cannot restore it. -/
theorem the_beginner_alone_would_refuse_the_other_role :
    lifts ⟨false, true, none, 1, 12⟩ 5 9 ⟨5, 9, 11, false, false⟩ = false
      ∧ (call ⟨false, true, none, 1, 12⟩ (some frozenByMember) (.restore 5 9)).1 = .restored := by decide

/-- An answer by the epoch and the key alone: a member learns that another caller's resume took place as if it were its own. -/
def answersByName (epoch retryKey : Nat) (db : Database) : Bool :=
  match db.resumed with
  | some ended => liftsByName epoch retryKey ended
  | none => false

theorem an_answer_without_its_beginner_tells_another_caller :
    answersByName 5 9 ⟨100, 7, [1], 5, none, some ⟨5, 9, 11, false, false⟩⟩ = true
      ∧ answers ⟨false, true, none, 1, 12⟩ 5 9 ⟨100, 7, [1], 5, none, some ⟨5, 9, 11, false, false⟩⟩ = false
      ∧ answers member 5 9 ⟨100, 7, [1], 5, none, some ⟨5, 9, 11, false, false⟩⟩ = true := by decide

/-- A freeze that counts as relied on at once: a hold found after it leaves the customer's database stopped. -/
def reliesAtOnce (standing : Suspension) : Suspension := { standing with reliedOn := true }

theorem a_freeze_relied_on_at_once_is_never_given_back :
    lifts member 5 9 (reliesAtOnce ⟨5, 9, 11, false, false⟩) = false
      ∧ (call member (some frozenByMember) (.resume 5 9)).1 = .resumed := by decide

/-- A missing receipt read as "never" without the watermark, although the order did act. -/
def learnsWithoutTheWatermark (key : Key) : Learns := if key.kept = true then .replay else .never

theorem a_deleted_receipt_would_say_never :
    learnsWithoutTheWatermark ⟨3, true, false⟩ = .never ∧ learns 4 ⟨3, true, false⟩ = .expired := by decide

end Controls

end RTDB.Cell.HostedSuspension
