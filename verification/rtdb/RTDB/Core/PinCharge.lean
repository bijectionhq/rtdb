import RTDB.Core.PinSettlement
import RTDB.Log.Contract
import Logkeeper.Budget

set_option autoImplicit false

namespace RTDB.Core.PinCharge

open RTDB.Core.PinSettlement

inductive Class where
  | read | durable | system
  deriving DecidableEq, Repr

def defaultSlots (durable : Bool) : Nat := if durable then 192 else 64

def defaultLimit (c : Class) : Nat := defaultSlots (decide (c = .durable))

/-- The projections retained by HistoryPinState and preserved by disarming. -/
structure Member where
  pin : Pin
  cls : Class
  account : Option Nat

inductive Scope where
  | cls (c : Class)
  | account (id : Nat)

def selected : Scope → Member → Bool
  | .cls c, m => decide (m.cls = c)
  | .account a, m => decide (m.account = some a)

/-- The requested class or scoped account at the register's own witness. -/
def members (scope : Scope) (lo : Time) (register : List Member) : List Pin :=
  (register.filter fun m => selected scope m && m.pin.holds lo).map Member.pin

def charged (live placement releases : Bool) : Bool := live && !(placement && releases)

def countStep (n : Nat) (inside charge : Bool) : Nat :=
  n + if inside && charge then 1 else 0

def releases (r : Req) (p : Pin) : Bool := decide (p.settling = some (r, .commit))

/-- The Rust loop over the unfiltered register, including the operator read (placement = false). -/
def scan (scope : Scope) (lo : Time) (r : Req) (placement : Bool) : List Member → Nat
  | [] => 0
  | m :: ms => countStep (scan scope lo r placement ms) (selected scope m)
      (charged (m.pin.holds lo) placement (releases r m.pin))

/-- The production iterator carries an accumulator, starting at zero.
This also bounds every prefix before another member is processed. -/
def accumulate (scope : Scope) (lo : Time) (r : Req) (placement : Bool) (n : Nat) (m : Member) : Nat :=
  countStep n (selected scope m) (charged (m.pin.holds lo) placement (releases r m.pin))

theorem fold_counts (scope : Scope) (lo : Time) (r : Req) (placement : Bool) (ms : List Member) (n : Nat) :
    ms.foldl (accumulate scope lo r placement) n = n + scan scope lo r placement ms := by
  induction ms generalizing n with
  | nil => simp [scan]
  | cons m ms ih =>
    rw [List.foldl_cons, ih, scan]
    unfold accumulate countStep
    omega

theorem prefix_room (scope : Scope) (lo : Time) (r : Req) (placement : Bool)
    (ms : List Member) (capacity : Nat) (room : ms.length < capacity) :
    ms.foldl (accumulate scope lo r placement) 0 < capacity := by
  rw [fold_counts, Nat.zero_add]
  suffices scan scope lo r placement ms ≤ ms.length from Nat.lt_of_le_of_lt this room
  clear room
  induction ms with
  | nil => exact Nat.le_refl 0
  | cons m ms ih =>
    rw [scan, List.length_cons]
    unfold countStep
    split <;> omega

theorem scan_counts (scope : Scope) (lo : Time) (r : Req) (placement : Bool) (ms : List Member) :
    scan scope lo r placement ms =
      ((members scope lo ms).filter fun p => !(placement && releases r p)).length := by
  induction ms with
  | nil => rfl
  | cons m ms ih =>
    rw [scan, ih]
    cases hs : selected scope m <;> cases hl : m.pin.holds lo <;>
      cases hr : releases r m.pin <;> cases placement <;>
      simp [members, countStep, charged, hs, hl, hr]

theorem operator_counts (scope : Scope) (lo : Time) (r : Req) (ms : List Member) :
    scan scope lo r false ms = (members scope lo ms).length := by
  simp [scan_counts]

/-- Settlement uses the actual receipt fold, including disarming and unrelated requests. -/
theorem committed_count (r : Req) (ps : List Pin) :
    (settleAll r true ps).length = (ps.filter fun p => !(true && releases r p)).length := by
  induction ps with
  | nil => rfl
  | cons p ps ih =>
    unfold settleAll at *
    cases h : p.settling with
    | none => simp [settlePin, releases, h, ih]
    | some arm =>
      obtain ⟨q, on⟩ := arm
      by_cases eq : q = r <;> cases on <;> simp [settlePin, releases, h, eq, ih]

theorem placement_charge (scope : Scope) (lo : Time) (r : Req) (ms : List Member) :
    scan scope lo r true ms = (settleAll r true (members scope lo ms)).length := by
  rw [scan_counts, committed_count]

/-- For one request's group the two receipts select complementary arms.
The smaller side is precisely the temporary excess. -/
def surviving (placements ends : Nat) : Nat := max placements ends

theorem excess (placements ends : Nat) :
    placements + ends = surviving placements ends + min placements ends := by
  unfold surviving
  omega

def armed (r : Req) (on : SettlesOn) (ps : List Pin) : Nat :=
  (ps.filter fun p => decide (p.settling = some (r, on))).length

theorem receipt_partition (r : Req) (ps : List Pin) (commit : Bool) :
    (settleAll r commit ps).length + armed r (if commit then .commit else .refusal) ps = ps.length := by
  unfold settleAll armed
  induction ps with
  | nil => rfl
  | cons p ps ih =>
    cases h : p.settling with
    | none => simp [settlePin, h]; omega
    | some arm =>
      obtain ⟨q, on⟩ := arm
      by_cases eq : q = r <;> cases on <;> cases commit <;>
        simp [settlePin, h, eq] at * <;> omega

theorem live_excess (r : Req) (ps : List Pin) :
    ps.length = surviving (settleAll r true ps).length (settleAll r false ps).length +
      min (armed r .refusal ps) (armed r .commit ps) := by
  have yes := receipt_partition r ps true
  have no := receipt_partition r ps false
  change (settleAll r true ps).length + armed r .commit ps = ps.length at yes
  change (settleAll r false ps).length + armed r .refusal ps = ps.length at no
  unfold surviving
  omega

/-- Admitting a fresh placement bounds the commit result directly.
Cancellation, including fence expiry, returns exactly the previous refusal result.
No global fitting-register hypothesis is used. -/
theorem admit_placement (scope : Scope) (lo : Time) (r : Req) (ms : List Member)
    (p : Pin) (hp : p.settling = some (r, .refusal)) (limit : Nat)
    (admit : RTDB.Log.Contract.admits limit (scan scope lo r true ms) 1 = true) :
    let ps := members scope lo ms
    (settleAll r true (p :: ps)).length ≤ limit ∧
    settleAll r false (p :: ps) = settleAll r false ps ∧
    (p :: ps).length ≤ limit + armed r .commit ps := by
  rw [RTDB.Log.Contract.admits_one, placement_charge] at admit
  have partition := receipt_partition r (members scope lo ms) true
  change (settleAll r true (members scope lo ms)).length + armed r .commit (members scope lo ms) = (members scope lo ms).length at partition
  constructor
  · simpa [settleAll, settlePin, hp] using Nat.succ_le_of_lt admit
  constructor
  · simp [settleAll, settlePin, hp]
  · rw [List.length_cons]
    omega

/-- Resolve all requests with one outcome per request. A class and an account each
run this fold on their own witnessed members, with no bound on unrelated scopes. -/
def keeps (answer : Req → Bool) (p : Pin) : Bool :=
  match p.settling with
  | none => true
  | some (r, .refusal) => answer r
  | some (r, .commit) => !(answer r)

def resolved (answer : Req → Bool) (ps : List Pin) := (ps.filter (keeps answer)).length

theorem resolved_le_charge {answer : Req → Bool} {r : Req} (yes : answer r = true) (ps : List Pin) :
    resolved answer ps ≤ (ps.filter fun p => !(true && releases r p)).length := by
  unfold resolved
  induction ps with
  | nil => exact Nat.le_refl 0
  | cons p ps ih =>
    by_cases h : p.settling = some (r, .commit)
    · have gone : keeps answer p = false := by simp [keeps, h, yes]
      have ends : releases r p = true := by simp [releases, h]
      simp only [List.filter_cons, gone, ends, Bool.true_and, Bool.not_true, Bool.false_eq_true, ite_false]
      exact ih
    · have stays : releases r p = false := by simp [releases, h]
      cases k : keeps answer p <;>
        simp only [List.filter_cons, stays, k, Bool.true_and, Bool.not_false, Bool.false_eq_true,
          ite_true, ite_false, List.length_cons] at ih ⊢ <;> omega

/-- An installation history allows arbitrarily many independent requests.
Ordinary acquisitions pay the full live count. A placement pays its scan. -/
inductive Installed (limit : Nat) : List Pin → Prop where
  | empty : Installed limit []
  | ordinary {ps : List Pin} {p : Pin} : Installed limit ps → ps.length < limit → Installed limit (p :: ps)
  | place {ps : List Pin} {p : Pin} {r : Req} : Installed limit ps → p.settling = some (r, .refusal) →
      (ps.filter fun q => !(true && releases r q)).length < limit → Installed limit (p :: ps)
  | reorder {ps qs : List Pin} : Installed limit ps → ps.Perm qs → Installed limit qs
  | renew {ps : List Pin} {p : Pin} (untilTime : Time) : Installed limit (p :: ps) → p.expires ≤ untilTime →
      Installed limit ({ p with expires := untilTime } :: ps)
  | release {ps p} : Installed limit (p :: ps) → Installed limit ps
  | arm {ps : List Pin} {p : Pin} (r : Req) : Installed limit (p :: ps) → p.settling = none →
      Installed limit ({ p with settling := some (r, .commit) } :: ps)
  | settle {ps} (r : Req) (commit : Bool) : Installed limit ps → Installed limit (settleAll r commit ps)

theorem install_placement (scope : Scope) (lo : Time) (r : Req) (ms : List Member)
    (p : Pin) (hp : p.settling = some (r, .refusal)) (limit : Nat)
    (prior : Installed limit (members scope lo ms))
    (admit : RTDB.Log.Contract.admits limit (scan scope lo r true ms) 1 = true) :
    Installed limit (p :: members scope lo ms) := by
  rw [RTDB.Log.Contract.admits_one, scan_counts] at admit
  exact .place prior hp admit

theorem resolved_settle (answer : Req → Bool) (r : Req) (commit : Bool) (ps : List Pin) :
    resolved answer (settleAll r commit ps) =
      resolved (fun q => if q = r then commit else answer q) ps := by
  unfold resolved settleAll
  induction ps with
  | nil => rfl
  | cons p ps ih =>
    cases h : p.settling with
    | none => simp [settlePin, keeps, h, ih]
    | some arm =>
      obtain ⟨q, on⟩ := arm
      by_cases eq : q = r
      · subst q
        cases on <;> cases commit <;> simp [settlePin, keeps, List.filter_cons, h, ih]
      · cases on <;> cases a : answer q <;>
          simp [settlePin, keeps, h, eq, a, ih]

theorem installed_fits {limit ps} (history : Installed limit ps) (answer : Req → Bool) :
    resolved answer ps ≤ limit := by
  induction history generalizing answer with
  | empty => simp [resolved]
  | @ordinary ps p _ room _ =>
    exact Nat.le_trans (List.length_filter_le _ _) (Nat.succ_le_of_lt room)
  | @place ps p r _ hp room ih =>
    have head : keeps answer p = answer r := by simp [keeps, hp]
    cases yes : answer r with
    | false =>
      simpa only [resolved, List.filter_cons, head, yes, Bool.false_eq_true, ite_false] using ih answer
    | true =>
      have bound := Nat.lt_of_le_of_lt (resolved_le_charge yes ps) room
      simpa only [resolved, List.filter_cons, head, yes, ite_true, List.length_cons] using Nat.succ_le_of_lt bound
  | reorder _ perm ih =>
    unfold resolved
    rw [← (perm.filter (keeps answer)).length_eq]
    exact ih answer
  | @renew ps p untilTime _ _ ih =>
    have same : keeps answer { p with expires := untilTime } = keeps answer p := rfl
    cases k : keeps answer p <;> simpa [resolved, same, k] using ih answer
  | @release ps p _ ih =>
    have bound := ih answer
    cases k : keeps answer p <;> simp [resolved, k] at bound ⊢ <;> omega
  | @arm ps p r _ hp ih =>
    have bound := ih answer
    cases k : answer r <;> simp [resolved, keeps, hp, k] at bound ⊢ <;> omega
  | settle r commit _ ih =>
    rw [resolved_settle]
    exact ih _

/-- Each bucket has one request and one class. The bound is attained by choosing
the side with the larger number of survivors independently in every bucket. -/
def groups (ps : List Pin) (keys : List Req) (answer : Req → Bool) : Nat :=
  (keys.map fun r => if answer r then armed r .refusal ps else armed r .commit ps).sum

def maximum (ps : List Pin) (keys : List Req) : Nat :=
  (keys.map fun r => surviving (armed r .refusal ps) (armed r .commit ps)).sum

theorem maximum_attained (ps : List Pin) (keys : List Req) :
    groups ps keys (fun r => decide (armed r .commit ps ≤ armed r .refusal ps)) = maximum ps keys := by
  unfold groups maximum
  induction keys with
  | nil => rfl
  | cons r rs ih =>
    rw [List.map_cons, List.map_cons, List.sum_cons, List.sum_cons, ih]
    simp only [decide_eq_true_eq, surviving]
    split <;> omega

def booked (keys : List Req) (p : Pin) : Bool :=
  match p.settling with
  | none => true
  | some (r, _) => decide (r ∈ keys)

/-- Account for a register member exactly once, in its request bucket or in the unarmed count.
The finite map supplies distinct keys. No coverage premise is required for the upper bound. -/
theorem buckets (keys : List Req) (unique : keys.Nodup) (answer : Req → Bool) (ps : List Pin) :
    (ps.filter fun p => p.settling.isNone).length + groups ps keys answer =
      (ps.filter fun p => booked keys p && keeps answer p).length := by
  induction keys with
  | nil =>
    simp only [groups, List.map_nil, List.sum_nil, Nat.add_zero]
    congr 1
    apply List.filter_congr
    intro p _
    cases h : p.settling with
    | none => simp [booked, keeps, h]
    | some arm => cases arm; simp [booked, h]
  | cons r rs ih =>
    obtain ⟨fresh, rest⟩ := List.nodup_cons.mp unique
    have splitGroup : groups ps (r :: rs) answer =
        (if answer r then armed r .refusal ps else armed r .commit ps) + groups ps rs answer := by
      simp [groups]
    rw [splitGroup, Nat.add_comm _ (groups ps rs answer), ← Nat.add_assoc, ih rest]
    clear ih splitGroup
    induction ps with
    | nil => simp [armed]
    | cons p ps ih =>
      cases h : p.settling with
      | none => cases a : answer r <;> simp [armed, booked, keeps, h, a] at * <;> omega
      | some arm =>
        obtain ⟨q, on⟩ := arm
        by_cases eq : q = r
        · subst q
          cases on <;> cases a : answer r <;>
            simp [armed, booked, keeps, h, a, fresh] at * <;> omega
        · cases on <;> cases a : answer r <;> cases b : answer q <;> by_cases mem : q ∈ rs <;>
            simp [armed, booked, keeps, h, a, b, eq, mem] at * <;> omega

theorem backstop_fits {limit ps} (history : Installed limit ps) (keys : List Req) (unique : keys.Nodup) :
    (ps.filter fun p => p.settling.isNone).length + maximum ps keys ≤ limit := by
  rw [← maximum_attained, buckets keys unique]
  let answer := fun r => decide (armed r .commit ps ≤ armed r .refusal ps)
  have subset : ∀ xs : List Pin, (xs.filter fun p => booked keys p && keeps answer p).length ≤ resolved answer xs := by
    intro xs
    unfold resolved
    induction xs with
    | nil => exact Nat.le_refl 0
    | cons p ps ih =>
      cases b : booked keys p <;> cases k : keeps answer p <;>
        simp only [List.filter_cons, b, k, Bool.true_and, Bool.false_and, Bool.false_eq_true,
          ite_true, ite_false, List.length_cons] <;> omega
  exact Nat.le_trans (subset ps) (installed_fits history answer)

/-- The installation check is sufficient even without the old generation's
admission history. The grouped map must enumerate every arm exactly once. -/
def reserve (ps : List Pin) (keys : List Req) : Nat :=
  (ps.filter fun p => p.settling.isNone).length + maximum ps keys

theorem recovered_fits (ps : List Pin) (keys : List Req) (unique : keys.Nodup)
    (complete : ∀ p ∈ ps, booked keys p = true) (answer : Req → Bool) :
    resolved answer ps ≤ reserve ps keys := by
  have same : (ps.filter fun p => booked keys p && keeps answer p) = ps.filter (keeps answer) := by
    apply List.filter_congr
    intro p hp
    simp [complete p hp]
  unfold resolved reserve
  rw [← same, ← buckets keys unique answer ps]
  apply Nat.add_le_add_left
  clear complete unique same
  induction keys with
  | nil => exact Nat.le_refl 0
  | cons r rs ih =>
    simp only [groups, maximum, List.map_cons, List.sum_cons] at ih ⊢
    apply Nat.add_le_add _ ih
    unfold surviving
    split <;> omega

/-- Even simultaneous unresolved handovers cannot more than double
the checked reserve. Every live arm survives at least one of the two
uniform assignments, including when a release reply is lost. -/
theorem live_bound (ps : List Pin) (keys : List Req) (unique : keys.Nodup)
    (complete : ∀ p ∈ ps, booked keys p = true) :
    ps.length ≤ 2 * reserve ps keys := by
  have yes := recovered_fits ps keys unique complete (fun _ => true)
  have no := recovered_fits ps keys unique complete (fun _ => false)
  suffices ps.length ≤ resolved (fun _ => true) ps + resolved (fun _ => false) ps by omega
  clear yes no complete
  induction ps with
  | nil => exact Nat.le_refl 0
  | cons p ps ih =>
    cases h : p.settling with
    | none => simp [resolved, keeps, h] at ih ⊢ <;> omega
    | some arm =>
      obtain ⟨r, on⟩ := arm
      cases on <;> simp [resolved, keeps, h] at ih ⊢ <;> omega

/-! ## Account quotas inside a class -/

theorem members_cons (scope : Scope) (lo : Time) (m : Member) (ms : List Member) :
    (members scope lo (m :: ms)).length =
      (members scope lo ms).length + if selected scope m && m.pin.holds lo then 1 else 0 := by
  cases hs : selected scope m <;> cases hl : m.pin.holds lo <;> simp [members, hs, hl]

theorem sum_le (accounts : List Nat) {f g : Nat → Nat} (le : ∀ b ∈ accounts, f b ≤ g b) :
    (accounts.map f).sum ≤ (accounts.map g).sum := by
  induction accounts with
  | nil => exact Nat.le_refl 0
  | cons b bs ih =>
    have head := le b (by simp)
    have tail := ih (fun x hx => le x (List.mem_cons_of_mem b hx))
    simp only [List.map_cons, List.sum_cons]
    omega

theorem sum_lt (accounts : List Nat) {f g : Nat → Nat} (le : ∀ b ∈ accounts, f b ≤ g b)
    {a : Nat} (mem : a ∈ accounts) (lt : f a < g a) : (accounts.map f).sum < (accounts.map g).sum := by
  induction accounts with
  | nil => cases mem
  | cons b bs ih =>
    have head := le b (by simp)
    have later : ∀ x ∈ bs, f x ≤ g x := fun x hx => le x (List.mem_cons_of_mem b hx)
    simp only [List.map_cons, List.sum_cons]
    rcases List.mem_cons.mp mem with same | rest
    · have tail := sum_le bs later
      rw [same] at lt
      omega
    · have tail := ih later rest
      omega

/-- If each pin of a class names an installed account, the accounts together hold at least the live pins of the class. -/
theorem class_le_accounts (c : Class) (accounts : List Nat) (lo : Time) (ms : List Member)
    (owned : ∀ m ∈ ms, m.cls = c → ∃ a ∈ accounts, m.account = some a) :
    (members (.cls c) lo ms).length ≤ (accounts.map fun a => (members (.account a) lo ms).length).sum := by
  induction ms with
  | nil => exact Nat.zero_le _
  | cons m ms ih =>
    have before := ih (fun x hx => owned x (List.mem_cons_of_mem m hx))
    have grows : ∀ b ∈ accounts, (members (.account b) lo ms).length ≤ (members (.account b) lo (m :: ms)).length := by
      intro b _
      rw [members_cons]
      exact Nat.le_add_right _ _
    rw [members_cons]
    by_cases counted : (selected (.cls c) m && m.pin.holds lo) = true
    · have both := counted
      rw [Bool.and_eq_true] at both
      obtain ⟨inClass, live⟩ := both
      obtain ⟨a, mem, named⟩ := owned m (by simp) (by simpa [selected] using inClass)
      have more : (members (.account a) lo ms).length < (members (.account a) lo (m :: ms)).length := by
        rw [members_cons]
        simp [selected, named, live]
      have total := sum_lt accounts grows mem more
      rw [ite_eq_left counted]
      omega
    · have total := sum_le accounts grows
      rw [ite_eq_right counted]
      omega

/-- **Within its quota, admitted by its class.** If the installed quotas together fit the class, an account that is
below its own quota finds a slot in the class, whatever the other accounts hold. -/
theorem installed_admits_within_quota (c : Class) (accounts : List Nat) (quota : Nat → Nat) (limit : Nat) (lo : Time)
    (ms : List Member) (owned : ∀ m ∈ ms, m.cls = c → ∃ a ∈ accounts, m.account = some a)
    (installed : (accounts.map quota).sum ≤ limit)
    (within : ∀ b ∈ accounts, (members (.account b) lo ms).length ≤ quota b)
    {a : Nat} (mem : a ∈ accounts) (ask : (members (.account a) lo ms).length < quota a) :
    RTDB.Log.Contract.admits limit (members (.cls c) lo ms).length 1 = true := by
  rw [RTDB.Log.Contract.admits_one]
  exact Nat.lt_of_lt_of_le
    (Nat.lt_of_le_of_lt (class_le_accounts c accounts lo ms owned) (sum_lt accounts within mem ask)) installed

/-- Quotas that overbook the class leave an account below its quota without a slot. -/
theorem overbooked_quotas_refuse :
    let held : Member := ⟨⟨1, none, 100, 0⟩, .read, some 1⟩
    (members (.account 2) 0 [held]).length < 1 ∧
      RTDB.Log.Contract.admits 1 (members (.cls .read) 0 [held]).length 1 = false := by decide

def allClasses : List Class := [.read, .durable, .system]

/-- Use the request's scan only in its own class.
Other classes retain their installed settlement bounds. -/
def admitScan {C : Type} [DecidableEq C] (all : List C) (limit reserved : C → Nat)
    (c : C) (scan : Nat) : Bool :=
  all.all fun x => if x = c then RTDB.Log.Contract.admits (limit x) scan 1
                   else RTDB.Log.Contract.admits (limit x) (reserved x) 0

theorem classes_scan_one {C : Type} [DecidableEq C] {all : List C} {limit reserved : C → Nat}
    (fits : ∀ x ∈ all, reserved x ≤ limit x) {c : C} (hc : c ∈ all) (scan : Nat) :
    admitScan all limit reserved c scan = true ↔ RTDB.Log.Contract.admits (limit c) scan 1 = true := by
  rw [admitScan, List.all_eq_true]
  constructor
  · intro ok
    simpa using ok c hc
  · intro ok x hx
    by_cases eq : x = c
    · simpa [eq] using ok
    · simp [eq, RTDB.Log.Contract.admits_iff, fits x hx]

/-- At replacement the backstop is checked for all classes.
A subsequent request pays the actual scan, including unrelated overlap in its class. -/
theorem installed_scan (limit : Class → Nat) (ps : Class → List Pin) (keys : Class → List Req)
    (checked : ∀ c, reserve (ps c) (keys c) ≤ limit c) (c : Class) (count : Nat) :
    admitScan allClasses limit (fun x => reserve (ps x) (keys x)) c count = true ↔
      RTDB.Log.Contract.admits (limit c) count 1 = true := by
  apply classes_scan_one
  · exact fun x _ => checked x
  · cases c <;> simp [allClasses]

theorem omitted_bucket_undercharges :
    let p : Pin := ⟨1, some (7, .commit), 100, 50⟩
    reserve [p] [] = 0 ∧ resolved (fun _ => false) [p] = 1 := by decide

/-- Insert A, then B, arm A, place its replacement and expire B before receipt.
The register can enumerate B first for expiry regardless of insertion order. -/
theorem interleaved_expiry :
    let a : Pin := ⟨1, none, 100, 50⟩
    let b : Pin := ⟨2, none, 20, 0⟩
    let old := { a with settling := some (7, .commit) }
    let next : Pin := ⟨3, some (7, .refusal), 100, 50⟩
    Installed 2 [next, old, b] ∧ Installed 2 [next, old] ∧
      settleAll 7 true [next, old] = [{ next with settling := none }] ∧
      settleAll 7 false [next, old] = [a] := by
  intro a b old next
  have first : Installed 2 [a] := .ordinary .empty (by decide)
  have both : Installed 2 [b, a] := .ordinary first (by simp)
  have armedA : Installed 2 [old, b] := .arm 7 (.reorder both (.swap _ _ _)) rfl
  have moving : Installed 2 [next, old, b] := .place (r := 7) armedA rfl (by change 1 < 2; decide)
  have beforeExpiry : Installed 2 [b, next, old] :=
    .reorder moving (.trans (.cons next (.swap _ _ _)) (.swap _ _ _))
  exact ⟨moving, .release beforeExpiry, rfl, rfl⟩

/-- Dropping the placement test would exempt two commit arms on refusal. -/
theorem commit_pair_overflows :
    let old : Pin := ⟨1, some (7, .commit), 100, 50⟩
    let next : Pin := ⟨2, some (7, .commit), 100, 50⟩
    charged true false (releases 7 old) = true ∧
    charged true true (releases 7 old) = false ∧
    (settleAll 7 false [next, old]).length > 1 := by decide

/-- CursorPinGrant.replay after liveness, account and cursor shape checks.
A pre-warning repeat keeps the original generation even after unrelated writes. -/
def replayEnrollment (held asked generation warning upper : Nat) : Option Nat :=
  if held = asked ∧ upper < warning then some generation else none

/-- A missing cursor, start or generation cannot yield a grant.
The caller compares the witnessed upper bound with the original warning. -/
def replayGrant (held : Option Nat) (asked : Nat) (generation : Option Nat) (started early : Bool) : Option Nat :=
  if started = true ∧ early = true ∧ held = some asked then generation else none

theorem replayGrant_iff (held : Option Nat) (asked : Nat) (generation : Option Nat) (started early : Bool) (atVersion : Nat) :
    replayGrant held asked generation started early = some atVersion ↔
      started = true ∧ early = true ∧ held = some asked ∧ generation = some atVersion := by
  unfold replayGrant
  split <;> grind

theorem enrolled_retry (held asked generation warning upper : Nat) :
    replayGrant (some held) asked (some generation) true (decide (upper < warning)) =
      replayEnrollment held asked generation warning upper := by
  simp [replayGrant, replayEnrollment, and_comm]

theorem retry_keeps_generation (after generation warning upper : Nat) (early : upper < warning) :
    replayEnrollment after after generation warning upper = some generation ∧
    replayEnrollment after after generation warning warning = none := by
  simp [replayEnrollment, early]

theorem stamping_head_changes_retry :
    replayEnrollment 1 1 2 10 4 ≠ some 3 ∧ replayEnrollment 1 2 2 10 4 = none := by decide

/-- HistoryPinState.covers_acknowledgement, after liveness, generation and
head checks. The second projection counts ordered control records. -/
def acknowledge (held asked : Nat) : Nat × Nat :=
  if asked ≤ held then (held, 0) else (asked, 1)

theorem acknowledgement_frontier (held asked : Nat) :
    (acknowledge held asked).1 = max held asked ∧
    ((acknowledge held asked).2 = 0 ↔ asked ≤ held) := by
  unfold acknowledge
  by_cases h : asked ≤ held
  · simp [h, Nat.max_eq_left h]
  · simp [h, Nat.max_eq_right (Nat.le_of_not_ge h)]

/-- After a lost reply, even an intervening forward acknowledgement by a
second handle cannot cause another charge or move the register back. -/
theorem covered_after_advance (held first later : Nat) (advanced : first ≤ later) :
    acknowledge (acknowledge held later).1 first = ((acknowledge held later).1, 0) := by
  have h : first ≤ (acknowledge held later).1 := by
    unfold acknowledge
    split <;> simp <;> omega
  generalize he : (acknowledge held later).1 = current at h ⊢
  simp [acknowledge, h]

theorem equal_commit_must_not_append :
    acknowledge 2 2 = (2, 0) ∧ (if 2 < 2 then 0 else 1 : Nat) ≠ 0 := by decide

end RTDB.Core.PinCharge
