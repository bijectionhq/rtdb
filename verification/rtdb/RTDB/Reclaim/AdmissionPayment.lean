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

end RTDB.Reclaim.Admission.Payment
