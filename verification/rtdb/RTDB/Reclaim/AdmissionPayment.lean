import RTDB.Reclaim.Admission
import RTDB.Reclaim.PhysicalRetirement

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
  readback : Option (Option (List UInt8))
  putAck : Bool
  localErase : Bool
  after : Bool
  absent : Bool
  comparison : Provider.Fork.Payment

/-- A successful recovery call provides either a conditional empty
write acknowledgement or a read of the tombstone itself. -/
def Answers.remote (a : Answers) : Bool :=
  PhysicalRetirement.remoteReceipt a.readback a.putAck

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
  | mk mounted before readback putAck localErase after absent result =>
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
  ⟨.retire, ⟨mount, true, none, true, true, true, true, outcome⟩, 0⟩

private theorem lost_probe (target : Option Nat) :
    ((probe none .interrupted).read (some target)).ack = false := by
  cases target <;> rfl

private theorem remote_probe (i j : Nat) :
    ((probe (some i) .applied).read (some (some j))).ack = true ↔ i = j := by
  by_cases eq : i = j
  · simp [probe, Visit.read, attempt, pay, check, call, eq, Result.ack,
      Answers.remote, PhysicalRetirement.remoteReceipt]
  · simp [probe, Visit.read, attempt, pay, call, eq, Result.ack]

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

open Kernel (Evidence Db verdict inventoryEmpty grant_inventory)

/-- An open name never pays. A closed name is marked only if one
of its attempted replacements took effect. -/
def marked (s : State) (visits : List Visit) : Bool :=
  match s with
  | (.available _ _, _) => false
  | (.closed, target) => (run (some target) visits).1.isNone

theorem grant_marker (objects progress ledger : List Nat) (rows : List (Nat × Bool))
    (name : Nat) (s : State) (visits : List Visit)
    (listed : (name, marked s visits) ∈ rows) {e : Evidence} {d : Db}
    (grant : verdict { e with inventoryEmpty := inventoryEmpty (sweepNames objects rows) progress ledger } = .gone d) :
    s.1 = .closed ∧ (run (some s.2) visits).1 = none := by
  have empty := (grant_inventory (e := e) (sweepNames objects rows) progress ledger grant).1
  have paid : marked s visits = true := by
    cases flag : marked s visits with
    | true => rfl
    | false =>
      rw [flag] at listed
      have present : name ∈ sweepNames objects rows := List.mem_append.mpr (Or.inr
        (List.mem_map.mpr ⟨(name, false), List.mem_filter.mpr ⟨listed, rfl⟩, rfl⟩))
      rw [empty] at present
      exact False.elim (List.not_mem_nil present)
  obtain ⟨g, t⟩ := s
  cases g with
  | available => contradiction
  | closed => exact ⟨rfl, Option.isNone_iff_eq_none.mp paid⟩

private theorem transfer {limit bucket : Nat} {s next : State}
    (sent : propose limit (.ship bucket) s = some next) :
    registerTransfer bucket s = some next := by
  obtain ⟨g, t⟩ := s
  cases g with
  | closed => contradiction
  | available =>
    simp only [propose] at sent
    split at sent
    · exact sent
    · contradiction

/-- A terminal grant for a listed name with an earlier registered
transfer requires a complete trace at that original bucket. The grant
does not by itself guarantee that the provider listed this name. -/
theorem grant_path {limit t finish bucket name : Nat}
    (state : Nat → State) (event : Nat → Option Edit)
    (prefixSteps : ∀ i, state (i + 1) = advance limit (state i) (event i))
    (sent : event t = some (.ship bucket)) (changed : state (t + 1) ≠ state t) (later : t < finish)
    (visits : List Visit) (objects progress ledger : List Nat) (rows : List (Nat × Bool))
    (listed : (name, marked (state finish) visits) ∈ rows) {e : Evidence} {d : Db}
    (grant : verdict { e with inventoryEmpty := inventoryEmpty (sweepNames objects rows) progress ledger } = .gone d) :
    state finish = (.closed, some bucket) ∧ ∃ v ∈ visits,
      v.answers.mounted = some bucket ∧
      (v.answers.putAck = true ∨ v.answers.readback = some (some [])) ∧
      v.answers.before = true ∧ v.answers.localErase = true ∧
      v.answers.after = true ∧ v.answers.absent = true ∧ v.answers.comparison.landed = true ∧
      ⟨path (some bucket) v.tag, .compared v.answers.comparison⟩ ∈ (run (some (some bucket)) visits).2 := by
  have steps (i : Nat) : CustodyChange (state i) (state (i + 1)) := by
    rw [prefixSteps]
    exact advance_step _ _ _
  obtain ⟨closed, done⟩ := grant_marker (e := e) objects progress ledger rows name _ visits listed grant
  have actual : propose limit (.ship bucket) (state t) = some (state (t + 1)) := by
    have result := prefixSteps t
    rw [sent, advance] at result
    cases decision : propose limit (.ship bucket) (state t) with
    | none =>
      rw [decision] at result
      exact False.elim (changed result)
    | some next =>
      rw [decision] at result
      exact congrArg some (Eq.symm result)
  have held := transfer_retained state steps (transfer actual) later
  rw [held] at done
  obtain ⟨before, v, rest, here, _, win, trace⟩ := first_payment (some bucket) visits done
  have facts := (refinement v.request v.answers (.closed, some bucket) v.tag).symm.trans win
  simp only [paidAt, canRetire, Option.isNone_some, Bool.false_or, Bool.and_eq_true,
    decide_eq_true_eq, Answers.remote, PhysicalRetirement.remoteReceipt, Bool.or_eq_true] at facts
  obtain ⟨⟨⟨⟨mount, recovery⟩, evicted, erased⟩, cleared, absent⟩, installed⟩ := facts
  refine ⟨Prod.ext closed held, v, ?_, mount, recovery, evicted, erased, cleared, absent, installed, ?_⟩
  · rw [here]
    exact List.mem_append.mpr (Or.inr (List.mem_cons_self ..))
  · rw [trace]
    exact List.mem_append.mpr (Or.inr (List.mem_cons_self ..))

def work (due : Due) (visits : List Visit) : Nat :=
  ((run due visits).2.map Result.calls).sum

theorem work_bound (due : Due) (visits : List Visit) : work due visits ≤ 7 * visits.length := by
  induction visits generalizing due with
  | nil => exact Nat.zero_le _
  | cons v tail ih =>
    have first : (v.read due).calls ≤ 7 := by
      cases due <;> exact bound _ _ _
    rw [List.length_cons, Nat.mul_succ, Nat.add_comm]
    simp only [work, run, List.map_cons, List.sum_cons]
    exact Nat.add_le_add first (ih _)

/-- Arbitrarily many attempts can consume the whole allowance without
paying the name. An upper bound on successful installations cannot
bound this work independently of the delivered calls. -/
theorem tight (bucket n : Nat) :
    let due := some (some bucket)
    let visits := List.replicate n (probe (some bucket) .interrupted)
    (run due visits).1 = due ∧ work due visits = 7 * n ∧ replies due visits = List.replicate n false := by
  have interruption :
      (probe (some bucket) .interrupted).read (some (some bucket)) =
        ⟨path (some bucket) 0, .compared .interrupted⟩ := by
    simp [Visit.read, probe, attempt, pay, check, call, path, Answers.remote,
      PhysicalRetirement.remoteReceipt]
  induction n with
  | zero => exact ⟨rfl, rfl, rfl⟩
  | succ n ih =>
    obtain ⟨same, charge, failures⟩ := ih
    simp only [work, replies] at charge failures
    simp only [work, replies, List.replicate_succ, run, interruption, Result.installed,
      Provider.Fork.Payment.landed, Bool.false_eq_true, ite_false, same, List.map_cons,
      List.sum_cons, charge, failures, Nat.mul_succ]
    exact ⟨trivial, Nat.add_comm 7 _, rfl⟩

/-- Two indistinguishable lost replies can leave different obligations.
A single additional request distinguishes the alternatives. -/
theorem lost_reply :
    let due := some none
    let missed := probe none .interrupted
    let applied := probe none .appliedReplyLost
    replies due [missed] = replies due [applied] ∧
    (run due [missed]).1 = due ∧ (run due [applied]).1 = none ∧
    replies due [missed, missed] ≠ replies due [applied, missed] := by
  exact ⟨rfl, rfl, rfl, by decide⟩

end RTDB.Reclaim.Admission.Payment
