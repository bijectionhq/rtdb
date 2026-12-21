import Std

set_option autoImplicit false

namespace RTDB.Transaction.Retry

/-- Microseconds per wait, indexed by completed waits across the call.
A new resolution of the same key does not reset this counter. -/
def backoff : Nat → Nat
  | 0 => 10000
  | n + 1 => min 500000 (2 * backoff n)

def cost : Nat → Nat
  | 0 => 0
  | n + 1 => cost n + backoff n

theorem capped (n : Nat) : backoff (n + 6) = 500000 := by
  induction n with
  | zero => rfl
  | succ n ih =>
    change min 500000 (2 * backoff (n + 6)) = 500000
    rw [ih]
    rfl

theorem cost_after_six (n : Nat) : cost (n + 6) = 630000 + 500000 * n := by
  induction n with
  | zero => rfl
  | succ n ih =>
    change cost (n + 6) + backoff (n + 6) = _
    rw [ih, capped]
    omega

/-- Maximum completed waits before a further send, with an exclusive limit. -/
def capacity (budget : Nat) : Nat :=
  if budget ≤ 10000 then 0
  else if budget ≤ 30000 then 1
  else if budget ≤ 70000 then 2
  else if budget ≤ 150000 then 3
  else if budget ≤ 310000 then 4
  else if budget ≤ 630000 then 5
  else 6 + (budget - 630001) / 500000

theorem capacity_iff (n budget : Nat) :
    cost n < budget ↔ 0 < budget ∧ n ≤ capacity budget := by
  have small : n = 0 ∨ n = 1 ∨ n = 2 ∨ n = 3 ∨ n = 4 ∨ n = 5 ∨ 6 ≤ n := by omega
  rcases small with rfl | rfl | rfl | rfl | rfl | rfl | large
  all_goals
    first
    | rw [show cost 0 = 0 from rfl]
    | rw [show cost 1 = 10000 from rfl]
    | rw [show cost 2 = 30000 from rfl]
    | rw [show cost 3 = 70000 from rfl]
    | rw [show cost 4 = 150000 from rfl]
    | rw [show cost 5 = 310000 from rfl]
    | rw [show cost n = 630000 + 500000 * (n - 6) by
           simpa [Nat.sub_add_cancel large] using cost_after_six (n - 6)]
  all_goals
    unfold capacity
    repeat' split
  all_goals omega

/-- Monotonic intervals and the two sampled wall times for one retry.
Wall readings are microseconds relative to admission, clipped below at
zero. The other fields are nanoseconds. A missing retry hint is zero. -/
structure Wait where
  preparingNs : Nat
  sentAt : Nat
  sendingNs : Nat
  repliedAt : Nat
  retryAfterNs : Nat
  sleepingNs : Nat

def send (w : Wait) (floor : Nat) : Nat :=
  max (floor + (w.preparingNs + 999) / 1000) w.sentAt

def reply (w : Wait) (floor : Nat) : Nat :=
  max (send w floor + (w.sendingNs + 999) / 1000) w.repliedAt

def delay (w : Wait) (i : Nat) : Nat :=
  max (backoff i * 1000) w.retryAfterNs

def advance (w : Wait) (floor i : Nat) : Nat :=
  reply w floor + (max (delay w i) w.sleepingNs + 999) / 1000

/-- Evaluate every interval, including those after a hypothetical refusal. -/
def run : List Wait → Nat → Nat → Nat
  | [], floor, _ => floor
  | w :: rest, floor, i => run rest (advance w floor i) (i + 1)

/-- Check each send and each proposed wait separately. The following
send is tried immediately after the final completed wait. -/
def deliver {A : Type} (answer : A) (budget : Nat) : List Wait → Nat → Nat → Option A
  | [], floor, _ => if floor < budget then some answer else none
  | w :: rest, floor, i =>
    if send w floor < budget ∧ reply w floor * 1000 + delay w i < budget * 1000 then
      deliver answer budget rest (advance w floor i) (i + 1)
    else none

theorem charged (waits : List Wait) (floor i : Nat) :
    floor ≤ run waits floor i ∧
    floor + cost (i + waits.length) ≤ run waits floor i + cost i := by
  induction waits generalizing floor i with
  | nil => simp [run]
  | cons w rest ih =>
    obtain ⟨le, spent⟩ := ih (advance w floor i) (i + 1)
    have step : floor + backoff i ≤ advance w floor i := by
      unfold advance reply delay send
      omega
    rw [run, List.length_cons, show i + (rest.length + 1) = i + 1 + rest.length by omega]
    rw [cost] at spent
    omega

theorem deliver_iff {A : Type} (answer requested : A) (budget : Nat)
    (waits : List Wait) (floor i : Nat) :
    deliver answer budget waits floor i = some requested ↔
      answer = requested ∧ run waits floor i < budget := by
  induction waits generalizing floor i with
  | nil => simp [deliver, run, and_comm]
  | cons w rest ih =>
    rw [deliver, run]
    split
    · exact ih _ _
    · rename_i refused
      have lower := (charged rest (advance w floor i) (i + 1)).1
      have spent : budget ≤ advance w floor i := by
        unfold advance reply at *
        omega
      simp [show ¬ run rest (advance w floor i) (i + 1) < budget by omega]

/-- One admissible timing environment attains the bound. The wall
stalls, every tick repeats and there is no retry hint. -/
def quiet : Wait := ⟨0, 0, 0, 0, 0, 0⟩

theorem quiet_run (n floor i : Nat) :
    run (List.replicate n quiet) floor i + cost i = floor + cost (i + n) := by
  induction n generalizing floor i with
  | zero => simp [run]
  | succ n ih =>
    have step : advance quiet floor i = floor + backoff i := by
      simp [advance, reply, send, delay, quiet]
      omega
    rw [List.replicate_succ, run, step, show i + (n + 1) = i + 1 + n by omega]
    have exactTail := ih (floor + backoff i) (i + 1)
    rw [cost] at exactTail
    omega

theorem possible_iff {A : Type} (answer : A) (budget n : Nat) :
    (∃ waits : List Wait, waits.length = n ∧ deliver answer budget waits 0 0 = some answer) ↔
      0 < budget ∧ n ≤ capacity budget := by
  rw [← capacity_iff]
  constructor
  · rintro ⟨waits, rfl, allowed⟩
    have live := ((deliver_iff ..).mp allowed).2
    have paid := (charged waits 0 0).2
    simp only [cost, Nat.add_zero, Nat.zero_add] at paid
    omega
  · intro live
    refine ⟨List.replicate n quiet, List.length_replicate, (deliver_iff ..).mpr ⟨rfl, ?_⟩⟩
    have chargedQuiet := quiet_run n 0 0
    simp only [cost, Nat.add_zero, Nat.zero_add] at chargedQuiet
    exact chargedQuiet ▸ live

end RTDB.Transaction.Retry
