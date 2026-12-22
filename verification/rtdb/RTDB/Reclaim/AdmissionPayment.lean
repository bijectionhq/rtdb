import RTDB.Reclaim.Admission
import RTDB.Reclaim.Provider

set_option autoImplicit false

/-!
Physical retirement of one immutable name. An attempt starts at a decoded
register read. Count one such read plus the calls issued by the caller,
including a call whose reply was lost. A provider call may perform many
internal operations. Tag comparison and the actual effects of the
providers are outside this model.
-/

namespace RTDB.Reclaim.Admission.Payment

open Kernel.Reservation

inductive Record where
  | pending (state : State)
  | settled

inductive Request where
  | retire
  | resume

inductive Effect where
  | before
  | recovery (bucket : Nat)
  | primary
  | after
  | head
  | replace (tag : Nat)
  deriving DecidableEq

/-- Only a mounted destination permitted by this family counts.
The two cache evictions and the fresh head have separate outcomes.
A false guard includes interruption before its result became usable.
The comparison outcome applies only if that operation is dispatched. -/
structure Answers where
  mounted : Option Nat
  before : Bool
  remote : Bool
  localErase : Bool
  after : Bool
  absent : Bool
  comparison : Provider.Fork.Payment

inductive Stop where
  | missing
  | held
  | skipped
  | verified
  | failed
  | compared (outcome : Provider.Fork.Payment)
  deriving DecidableEq

structure Result where
  effects : List Effect
  stop : Stop

def Result.installed (result : Result) : Bool :=
  match result.stop with
  | .compared p => p.landed
  | _ => false

def Result.ack (result : Result) : Bool :=
  match result.stop with
  | .verified | .skipped | .compared .applied => true
  | _ => false

private def call (action : Effect) (ok : Bool) (next : Result) : Result :=
  if ok then ⟨action :: next.effects, next.stop⟩ else ⟨[action], .failed⟩

private def check (a : Answers) (next : Result) : Result :=
  call .after a.after (call .head a.absent next)

private def pay (target : Option Nat) (tag : Nat) (a : Answers) : Result :=
  let localWork := call .primary a.localErase
    (check a ⟨[.replace tag], .compared a.comparison⟩)
  call .before a.before (match target with
    | none => localWork
    | some bucket =>
      if a.mounted = some bucket then call (.recovery bucket) a.remote localWork
      else ⟨[], .failed⟩)

/-- Explicit retirement rechecks the primary after settlement.
A scan skips an open or already settled register without certifying absence. -/
def attempt (request : Request) (a : Answers) : Option (Record × Nat) → Result
  | none => ⟨[], match request with | .retire => .held | .resume => .missing⟩
  | some (.pending (.available _ _, _), _) =>
    ⟨[], match request with | .retire => .held | .resume => .skipped⟩
  | some (.settled, _) =>
    match request with
    | .retire => check a ⟨[], .verified⟩
    | .resume => ⟨[], .skipped⟩
  | some (.pending (.closed, target), tag) => pay target tag a

private theorem called (action : Effect) (ok : Bool) (next : Result) :
    (call action ok next).installed = (ok && next.installed) := by
  cases ok <;> rfl

/-- The gate law is the projection of the ordered program, including
the two possible cache failures. The provider's actual installation
is independent of the delivery of the reply. -/
theorem refinement (request : Request) (a : Answers) (s : State) (tag : Nat) :
    (attempt request a (some (.pending s, tag))).installed =
      paidAt s a.mounted a.remote (a.before && a.localErase)
        (a.after && a.absent) a.comparison.landed := by
  obtain ⟨g, t⟩ := s
  cases g with
  | available => cases request <;> rfl
  | closed =>
    cases t with
    | none =>
      simp only [attempt, pay, check, called]
      simp [paidAt, canRetire, Result.installed, Bool.and_assoc]
    | some bucket =>
      by_cases permit : a.mounted = some bucket
      · simp only [attempt, pay, check, ite_eq_left permit, called]
        simp [paidAt, canRetire, permit, Result.installed,
          Bool.and_assoc, Bool.and_comm, Bool.and_left_comm]
      · simp only [attempt, pay, ite_eq_right permit, called]
        simp [paidAt, canRetire, permit, Result.installed]

theorem wrong_mount (request : Request) (a : Answers) (bucket tag : Nat)
    (wrong : a.mounted ≠ some bucket) :
    attempt request a (some (.pending (.closed, some bucket), tag)) = ⟨[.before], .failed⟩ := by
  simp only [attempt, pay, ite_eq_right wrong, call]
  split <;> rfl

theorem settled (a : Answers) (tag : Nat) :
    attempt .resume a (some (.settled, tag)) = ⟨[], .skipped⟩ ∧
    (attempt .retire a (some (.settled, tag))).ack = (a.after && a.absent) ∧
    (attempt .retire a (some (.settled, tag))).effects =
      if a.after then [.after, .head] else [.after] := by
  cases a with
  | mk mounted before remote localErase after absent result =>
    cases after <;> cases absent <;> exact ⟨rfl, rfl, rfl⟩

/-- The order and target of every call that can install a marker.
A recorded transfer adds one call at the original destination. -/
def path (target : Option Nat) (tag : Nat) : List Effect :=
  .before :: ((target.map Effect.recovery).toList ++ [.primary, .after, .head, .replace tag])

theorem installed_iff (request : Request) (a : Answers) (s : State) (tag : Nat) :
    (attempt request a (some (.pending s, tag))).installed = true ↔
    ∃ target, s = (.closed, target) ∧
      attempt request a (some (.pending s, tag)) = ⟨path target tag, .compared a.comparison⟩ ∧
      a.comparison.landed = true := by
  constructor
  · rw [refinement]
    obtain ⟨g, t⟩ := s
    cases g with
    | available => simp [paidAt, canRetire]
    | closed =>
      cases t with
      | none =>
        simp only [paidAt, canRetire, Option.isNone_none, Bool.true_or, Bool.true_and,
          Bool.and_eq_true]
        rintro ⟨⟨⟨first, erased⟩, last, absent⟩, paid⟩
        refine ⟨none, rfl, ?_, paid⟩
        simp only [attempt, pay, check, call, first, erased, last, absent, ite_true]
        rfl
      | some bucket =>
        simp only [paidAt, canRetire, Option.isNone_some, Bool.false_or,
          Bool.and_eq_true, decide_eq_true_eq]
        rintro ⟨⟨⟨⟨mount, remote⟩, first, erased⟩, last, absent⟩, paid⟩
        refine ⟨some bucket, rfl, ?_, paid⟩
        simp only [attempt, pay, check, call, mount, remote, first, erased, last, absent, ite_true]
        rfl
  · rintro ⟨_, _, exactPath, paid⟩
    rw [exactPath]
    exact paid

private theorem next_call (op : Effect) (ok : Bool) (next : Result)
    {n : Nat} (bound : next.effects.length ≤ n) :
    (call op ok next).effects.length ≤ n + 1 := by
  cases ok with
  | false => exact Nat.succ_le_succ (Nat.zero_le _)
  | true => exact Nat.succ_le_succ bound

def Result.calls (result : Result) : Nat := result.effects.length + 1

/-- Count a register read even on refusal. A wrong mount cannot
silently consume a primary erase. -/
theorem bound (request : Request) (a : Answers) (sample : Option (Record × Nat)) :
    (attempt request a sample).calls ≤ 7 := by
  apply Nat.succ_le_succ
  rcases sample with _ | ⟨s, tag⟩
  · exact Nat.zero_le _
  cases s with
  | settled =>
    cases request with
    | resume => exact Nat.zero_le _
    | retire => exact next_call _ _ _ (next_call _ _ _ (Nat.zero_le _))
  | pending state =>
    obtain ⟨g, t⟩ := state
    cases g with
    | available => exact Nat.zero_le _
    | closed =>
      cases t with
      | none =>
        simp only [attempt, pay, check]
        repeat' apply next_call
        exact Nat.le_succ 1
      | some bucket =>
        by_cases mount : a.mounted = some bucket
        · simp only [attempt, pay, check, ite_eq_left mount]
          repeat' apply next_call
          exact Nat.le_refl _
        · rw [wrong_mount request a bucket tag mount]
          exact Nat.succ_le_succ (Nat.zero_le _)

theorem exact_cost (request : Request) (a : Answers) (s : State) (tag : Nat)
    (paid : (attempt request a (some (.pending s, tag))).installed = true) :
    (attempt request a (some (.pending s, tag))).calls = 6 + cost s.2 := by
  obtain ⟨target, rfl, steps, _⟩ := (installed_iff request a s tag).mp paid
  rw [steps]
  cases target <;> rfl

/-- The outstanding target at a closed name. An outer none denotes
the permanent settled fence after discarding the transfer destination. -/
abbrev Due := Option (Option Nat)

structure Visit where
  request : Request
  answers : Answers
  tag : Nat

def Visit.read (v : Visit) : Due → Result
  | none => attempt v.request v.answers (some (.settled, v.tag))
  | some target => attempt v.request v.answers (some (.pending (.closed, target), v.tag))

/-- Successive attempts each obtain a fresh sample after the prior
call's effect. Stale concurrent samples may still dispatch an erase. -/
def run (due : Due) : List Visit → Due × List Result
  | [] => (due, [])
  | v :: tail =>
    let observed := v.read due
    let later := run (if observed.installed then none else due) tail
    (later.1, observed :: later.2)

private theorem paid_read (v : Visit) : (v.read none).installed = false := by
  cases v with
  | mk request a tag =>
    cases request with
    | resume => rfl
    | retire =>
      simp only [Visit.read, attempt, check, called]
      simp [Result.installed]

theorem paid_run (tail : List Visit) :
    run none tail = (none, tail.map (fun v => v.read none)) := by
  induction tail with
  | nil => rfl
  | cons v tail ih => simp only [run, paid_read, Bool.false_eq_true, ite_false, ih, List.map_cons]

theorem unchanged (target : Option Nat) (tail : List Visit) :
    (run (some target) tail).1 = some target ↔
      ∀ v ∈ tail, (v.read (some target)).installed = false := by
  induction tail with
  | nil => simp [run]
  | cons v tail ih =>
    cases win : (v.read (some target)).installed
    · simp [run, win, ih]
    · simp [run, win, paid_run]

/-- Settlement is witnessed by one actual complete attempt, preceded
by failed attempts and followed only by readback. This includes a lost
reply to the successful replacement. -/
theorem first_payment (target : Option Nat) (trials : List Visit)
    (done : (run (some target) trials).1 = none) :
    ∃ before v rest, trials = before ++ v :: rest ∧
      (∀ w ∈ before, (w.read (some target)).installed = false) ∧
      (v.read (some target)).installed = true ∧
      (run (some target) trials).2 =
        before.map (fun w => w.read (some target)) ++
        ⟨path target v.tag, .compared v.answers.comparison⟩ :: rest.map (fun w => w.read none) := by
  induction trials with
  | nil => contradiction
  | cons v tail ih =>
    cases win : (v.read (some target)).installed with
    | true =>
      obtain ⟨dest, same, trace, _⟩ :=
        (installed_iff v.request v.answers (.closed, target) v.tag).mp win
      have eq : target = dest := congrArg Prod.snd same
      subst dest
      refine ⟨[], v, tail, rfl, by simp, win, ?_⟩
      simp only [run, win, ite_true, paid_run, List.map_nil, List.nil_append]
      rw [show v.read (some target) = _ from trace]
    | false =>
      simp only [run, win, Bool.false_eq_true, ite_false] at done
      obtain ⟨before, w, rest, eq, failed, success, trace⟩ := ih done
      refine ⟨v :: before, w, rest, ?_, ?_, success, ?_⟩
      · rw [eq]
        rfl
      · intro t h
        rcases List.mem_cons.mp h with rfl | prior
        · exact win
        · exact failed t prior
      · simp only [run, win, Bool.false_eq_true, ite_false, trace, List.map_cons, List.cons_append]

/-- An observer receives the success bits alone, with no view of the
register, tag, attempted operations or provider error. -/
def replies (due : Due) (visits : List Visit) : List Bool :=
  (run due visits).2.map Result.ack

private def probe (mount : Option Nat) (outcome : Provider.Fork.Payment) : Visit :=
  ⟨.retire, ⟨mount, true, true, true, true, true, outcome⟩, 0⟩

private theorem lost_probe (target : Option Nat) :
    ((probe none .interrupted).read (some target)).ack = false := by
  cases target <;> rfl

private theorem remote_probe (i j : Nat) :
    ((probe (some i) .applied).read (some (some j))).ack = true ↔ i = j := by
  by_cases eq : i = j <;> simp [probe, Visit.read, attempt, pay, check, call, eq, Result.ack]

/-- Every distinct pair of obligations can be separated by one explicit
retirement with a suitable mount and provider outcomes. No test needs
the scan operation or disclosure of a stored destination. -/
theorem distinguish (x y : Due) (same : ∀ v : Visit, (v.read x).ack = (v.read y).ack) : x = y := by
  cases x with
  | none =>
    cases y with
    | none => rfl
    | some target =>
      have bad := same (probe none .interrupted)
      rw [lost_probe] at bad
      contradiction
  | some target =>
    cases y with
    | none =>
      have bad := same (probe none .interrupted)
      rw [lost_probe] at bad
      contradiction
    | some next =>
      cases target with
      | none =>
        cases next with
        | none => rfl
        | some _ => exact False.elim (Bool.noConfusion (same (probe none .applied)))
      | some i =>
        cases next with
        | none => exact False.elim (Bool.noConfusion (same (probe none .applied)))
        | some j =>
          have accepted := (remote_probe i i).mpr rfl
          rw [same] at accepted
          rw [(remote_probe i j).mp accepted]

theorem replies_iff (x y : Due) : replies x = replies y ↔ x = y := by
  refine ⟨fun same => distinguish x y (fun v => ?_), fun same => congrArg replies same⟩
  exact (List.cons.inj (congrFun same [v])).1

theorem retained (target : Option Nat) (visits : List Visit) :
    (run (some target) visits).1 = some target ∨ (run (some target) visits).1 = none := by
  induction visits with
  | nil => exact .inl rfl
  | cons v tail ih =>
    cases h : (v.read (some target)).installed with
    | true => exact .inr (by simp [run, h, paid_run])
    | false => simpa only [run, h, Bool.false_eq_true, ite_false] using ih

open RTDB.Core.Encoding

/-- Only the original target needs a finite namespace. The history
length, provider tags and future interactions remain unrestricted. -/
abbrev History := Option Nat × List Visit

def allowed (limit buckets : Nat) (h : History) : Prop :=
  Issued limit (.closed, h.1) ∧ ∀ i, h.1 = some i → i < buckets

def remaining (h : History) : Due := (run (some h.1) h.2).1

private def included (buckets : Nat) : Due → Prop
  | none | some none => True
  | some (some i) => i < buckets

private def codes (buckets : Nat) : Ranking (included buckets) (buckets + 2) where
  rank
    | none => 0
    | some none => 1
    | some (some i) => i + 2
  decode
    | 0 => none
    | 1 => some none
    | i + 2 => some (some i)
  positive := Nat.zero_lt_succ _
  packed := by
    rintro (_ | (_ | i)) valid
    · exact ⟨Nat.zero_lt_succ _, rfl⟩
    · exact ⟨Nat.succ_lt_succ (Nat.zero_lt_succ _), rfl⟩
    · exact ⟨Nat.succ_lt_succ (Nat.succ_lt_succ valid), rfl⟩
  unpacked := by
    rintro (_ | (_ | i)) bound
    · exact ⟨trivial, rfl⟩
    · exact ⟨trivial, rfl⟩
    · exact ⟨Nat.lt_of_succ_lt_succ (Nat.lt_of_succ_lt_succ bound), rfl⟩

private theorem target_iff (limit buckets : Nat) (target : Option Nat) (visits : List Visit) :
    allowed limit buckets (target, visits) ↔
      included (if limit = 0 then 0 else buckets) (some target) := by
  cases target with
  | none => simp [allowed, reachable, Valid, cost, included]
  | some i =>
    simp only [allowed, reachable, Valid, cost, included, Option.some.injEq]
    by_cases zero : limit = 0
    · simp [zero]
    · simp [zero, show 1 ≤ limit from Nat.pos_of_ne_zero zero]

/-- At positive capacity, the number of observable classes is the
number of possible destinations plus one local debt and one paid marker.
At capacity zero no transfer was ever possible. -/
theorem exact_codes (limit buckets width : Nat) :
    Fits (allowed limit buckets) (fun h => replies (remaining h)) width ↔
      (if limit = 0 then 0 else buckets) + 2 ≤ width := by
  refine (codes (if limit = 0 then 0 else buckets)).quotient_iff remaining _ ?_ ?_
    (fun _ _ _ _ => replies_iff _ _)
  · rintro ⟨target, visits⟩ ok
    unfold remaining
    rcases retained target visits with prior | paid
    · rw [prior]
      exact (target_iff _ _ _ _).mp ok
    · rw [paid]
      trivial
  · rintro (_ | target) valid
    · refine ⟨(none, [probe none .applied]), (target_iff _ _ _ _).mpr trivial, rfl⟩
    · exact ⟨(target, []), (target_iff _ _ _ _).mpr valid, rfl⟩

end RTDB.Reclaim.Admission.Payment
