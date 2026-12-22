import Std

set_option linter.unusedVariables false

/-!
Who suspends, reads the suspension of, resumes and restores a database of a hosted cell.

A Drop and a Restore run only over a suspension, so a customer's service has to suspend its databases, and a suspension stops
every commit. So the verbs that begin, read and end one need the right of the acts that they serve and a member of the
database's audience, and a caller lifts only what its own order froze. Bijection relies on the last part when it decides about
legal holds under a suspension: no other hosted caller's Resume lets the database commit again. An operator freezes a
database to look at something, and no hosted caller's Restore undoes commits under that freeze.

Production correspondence:
- `Caller.recover`: `BoundLifecycle::admit` with `access_step::admits` (Verus area `lifecycle_access`), over a leaf that
  covers the cell (`AdmittedCapability::admits_lifecycle`). `Caller.member`: the first delegated key or the account.
- `Database.audience`: the audience that the birth recorded (`RTDB.Cell.FixedAudience`). A database that the cell does not
  know is `none`, and one that is not attached has nobody in its audience.
- `call`: the arms of `LifecycleApi::dispatch` in `adapter-server/src/cell/lifecycle/hosted.rs`, where
  `require_audience` comes before every read of the database.
- `Suspension.beganBy`: `SuspensionId.began_by`, written by the act that suspends. `lifts`: `restore_step::admit_resume` and
  `restore_step::admit_restore` (Verus area `restore_step`). The second also compares the fence, the database and the hold
  decision, which only refuse more.
- A `Caller.operator` is the configured operator of the cell, who presents no capability.

That the principal of a caller is fixed by its first delegated key and account is `lifecycle_principal`, whose hash is an
input here. The lost answer and the exact repeat are answered from the receipt (`RTDB.Cell.Receipts`). A Drop is left out: it
ends a database under the suspension of anybody, because a legal hold is the means to stop a deletion, and a freeze is not.
-/

namespace RTDB.Cell.HostedSuspension

structure Suspension where
  epoch : Nat
  retryKey : Nat
  beganBy : Nat
  deriving DecidableEq, Repr

structure Caller where
  operator : Bool
  recover : Bool
  member : Nat
  principal : Nat
  deriving DecidableEq, Repr

structure Database where
  audience : List Nat
  /-- The highest epoch that a resume or a restore retired. -/
  retired : Nat
  suspension : Option Suspension
  deriving DecidableEq, Repr

inductive Call where
  | suspend (epoch retryKey : Nat)
  | read
  | resume (epoch retryKey : Nat)
  | restore (epoch retryKey : Nat)
  deriving DecidableEq, Repr

inductive Answer where
  | forbidden
  | gone
  | suspended (standing : Suspension)
  | running
  | noDecision
  | resumed
  | restored
  | stale
  deriving DecidableEq, Repr

/-- The gate of the four verbs. `none` is a database that the cell does not know. -/
def admitted (c : Caller) (db : Option Database) : Bool :=
  c.operator || (c.recover && match db with
    | some held => held.audience.contains c.member
    | none => false)

def lifts (c : Caller) (epoch retryKey : Nat) (standing : Suspension) : Bool :=
  epoch == standing.epoch && retryKey == standing.retryKey && (c.operator || c.principal == standing.beganBy)

/-- What an admitted call does. -/
def act (c : Caller) (db : Database) : Call → Answer × Database
  | .suspend epoch retryKey =>
      match db.suspension with
      | some standing =>
          if standing = ⟨epoch, retryKey, c.principal⟩ then (.suspended standing, db)
          else if epoch ≤ db.retired then (.gone, db) else (.suspended standing, db)
      | none =>
          if epoch ≤ db.retired then (.gone, db)
          else (.suspended ⟨epoch, retryKey, c.principal⟩, { db with suspension := some ⟨epoch, retryKey, c.principal⟩ })
  | .read =>
      match db.suspension with
      | some standing => (.suspended standing, db)
      | none => (.running, db)
  | .resume epoch retryKey =>
      match db.suspension with
      | some standing =>
          if lifts c epoch retryKey standing = true then
            (.resumed, { db with suspension := none, retired := max db.retired standing.epoch })
          else if epoch ≤ db.retired then (.gone, db) else (.suspended standing, db)
      | none => (.noDecision, db)
  | .restore epoch retryKey =>
      match db.suspension with
      | some standing =>
          if lifts c epoch retryKey standing = true then
            (.restored, { db with suspension := none, retired := max db.retired standing.epoch })
          else (.suspended standing, db)
      | none => (.stale, db)

def call (c : Caller) (db : Option Database) (asked : Call) : Answer × Option Database :=
  if admitted c db = true then
    match db with
    | some held => ((act c held asked).1, some (act c held asked).2)
    | none => (.gone, none)
  else (.forbidden, db)

/-- A hosted caller gets another answer than Forbidden only with Recover and in the audience. -/
theorem only_recover_in_the_audience (c : Caller) (db : Option Database) (asked : Call) (hosted : c.operator = false)
    (answered : (call c db asked).1 ≠ .forbidden) :
    c.recover = true ∧ ∃ held, db = some held ∧ held.audience.contains c.member = true := by
  by_cases gate : admitted c db = true
  · cases db with
    | none => simp [admitted, hosted] at gate
    | some held =>
        simp only [admitted, hosted, Bool.false_or, Bool.and_eq_true] at gate
        exact ⟨gate.1, held, rfl, gate.2⟩
  · exact absurd (by simp [call, gate]) answered

/-- A caller outside the audience gets one answer, whether the database exists, is stopped or runs, and changes nothing. -/
theorem outsiders_learn_nothing (c : Caller) (db : Option Database) (asked : Call) (hosted : c.operator = false)
    (outside : ∀ held, db = some held → held.audience.contains c.member = false) :
    call c db asked = (.forbidden, db) := by
  have closed : admitted c db = false := by
    cases db with
    | none => simp [admitted, hosted]
    | some held =>
        have absent := outside held rfl
        simp only [admitted, hosted, absent, Bool.and_false, Bool.or_self]
  simp [call, closed]

/-- A hosted caller resumes a database only from the suspension that its own order began, by its epoch and its key. -/
theorem a_resume_is_the_beginners (c : Caller) (held : Database) (epoch retryKey : Nat) (hosted : c.operator = false)
    (resumed : (call c (some held) (.resume epoch retryKey)).1 = .resumed) :
    held.suspension = some ⟨epoch, retryKey, c.principal⟩ := by
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, if_true] at resumed
    cases stands : held.suspension with
    | none => simp [act, stands] at resumed
    | some standing =>
        by_cases may : lifts c epoch retryKey standing = true
        · simp only [lifts, hosted, Bool.false_or, Bool.and_eq_true, beq_iff_eq] at may
          obtain ⟨⟨sameEpoch, sameKey⟩, samePrincipal⟩ := may
          cases standing
          simp_all
        · by_cases old : epoch ≤ held.retired <;> simp [act, stands, may, old] at resumed
  · simp [call, gate] at resumed

/-- A hosted caller's restore undoes commits only under the suspension that its own order began. -/
theorem a_restore_is_the_beginners (c : Caller) (held : Database) (epoch retryKey : Nat) (hosted : c.operator = false)
    (restored : (call c (some held) (.restore epoch retryKey)).1 = .restored) :
    held.suspension = some ⟨epoch, retryKey, c.principal⟩ := by
  by_cases gate : admitted c (some held) = true
  · simp only [call, gate, if_true] at restored
    cases stands : held.suspension with
    | none => simp [act, stands] at restored
    | some standing =>
        by_cases may : lifts c epoch retryKey standing = true
        · simp only [lifts, hosted, Bool.false_or, Bool.and_eq_true, beq_iff_eq] at may
          obtain ⟨⟨sameEpoch, sameKey⟩, samePrincipal⟩ := may
          cases standing
          simp_all
        · simp [act, stands, may] at restored
  · simp [call, gate] at restored

/-- A suspension that somebody else began stands after every call of a hosted caller. -/
theorem a_foreign_freeze_stands (c : Caller) (held : Database) (standing : Suspension) (asked : Call)
    (hosted : c.operator = false) (stands : held.suspension = some standing) (foreign : standing.beganBy ≠ c.principal) :
    (call c (some held) asked).2 = some held := by
  by_cases gate : admitted c (some held) = true
  · have unmoved : (act c held asked).2 = held := by
      cases asked with
      | suspend epoch retryKey =>
          by_cases own : standing = ⟨epoch, retryKey, c.principal⟩
          · simp [act, stands, own]
          · by_cases old : epoch ≤ held.retired <;> simp [act, stands, own, old]
      | read => simp [act, stands]
      | resume epoch retryKey =>
          have other : ¬ c.principal = standing.beganBy := fun same => foreign same.symm
          have closed : lifts c epoch retryKey standing = false := by simp [lifts, hosted, other]
          by_cases old : epoch ≤ held.retired <;> simp [act, stands, closed, old]
      | restore epoch retryKey =>
          have other : ¬ c.principal = standing.beganBy := fun same => foreign same.symm
          have closed : lifts c epoch retryKey standing = false := by simp [lifts, hosted, other]
          simp [act, stands, closed]
    simp [call, gate, unmoved]
  · simp [call, gate]

/-! ## Controls

Each is the gate with one part left out, and the law that it breaks. -/

namespace Controls

def member : Caller := ⟨false, true, 1, 11⟩
def frozenByOperator : Database := ⟨[1], 0, some ⟨5, 9, 77⟩⟩

/-- Coverage of the cell without the audience: a stranger stops another tenant's database. -/
def admittedByRightAlone (c : Caller) (_ : Option Database) : Bool := c.operator || c.recover

theorem a_right_without_the_audience_admits_a_stranger :
    admittedByRightAlone ⟨false, true, 2, 22⟩ (some ⟨[1], 0, none⟩) = true
      ∧ admitted ⟨false, true, 2, 22⟩ (some ⟨[1], 0, none⟩) = false := by decide

/-- The epoch and the key alone, which `read` tells every member: a member lifts the operator's freeze. -/
def liftsByName (epoch retryKey : Nat) (standing : Suspension) : Bool :=
  epoch == standing.epoch && retryKey == standing.retryKey

theorem a_name_without_its_beginner_lifts_the_operators_freeze :
    liftsByName 5 9 ⟨5, 9, 77⟩ = true
      ∧ (call member (some frozenByOperator) (.resume 5 9)).2 = some frozenByOperator
      ∧ (call member (some frozenByOperator) (.restore 5 9)).2 = some frozenByOperator := by decide

end Controls

end RTDB.Cell.HostedSuspension
