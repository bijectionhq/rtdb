import Logkeeper.Admission
import Std

/-!
One history per physical mount, database and purge. Positions order provider events,
including effects whose replies never arrived. A retry observing a pending marker is
a new attempt. A hit on an already filled address acquires no write right.
-/
namespace RTDB.Read.WitnessCustody

structure Reservation where
  sample : Nat
  marker : Nat
  cut : Nat
  pending : Option Nat
  touches : Prop

structure Attempt extends Reservation where
  key : Nat
  tag : Nat
  validate : Nat

/-- Ordinary and separately recorded fused slots. Equal addresses share one
reservation observation. A missing slot contributes no send authority. -/
def requested (ordinary : List (Option Nat)) (fused : List (List (Option Nat))) : List Nat :=
  (ordinary ++ fused.flatten).filterMap id

def lastMarker (reserve : Nat → Reservation) : List Nat → Nat
  | [] => 0
  | key :: rest => max (reserve key).marker (lastMarker reserve rest)

theorem marker_le_last (reserve : Nat → Reservation) (keys : List Nat)
    (key : Nat) (member : key ∈ keys) : (reserve key).marker ≤ lastMarker reserve keys := by
  induction keys with
  | nil => simp at member
  | cons head rest ih =>
    rw [lastMarker]
    rcases List.mem_cons.mp member with rfl | tail
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih tail) (Nat.le_max_right _ _)

/-- The shared post-loop validation event occurs after the final marker
observation. Delay counts intervening provider events, including other mounts. -/
def issued (keys : List Nat) (reserve : Nat → Reservation) (delay : Nat) (a : Attempt) : Prop :=
  ∃ key ∈ keys, ∃ tag, (reserve key).pending = some tag ∧
    a = ⟨reserve key, key, tag, lastMarker reserve keys + delay + 1⟩

theorem issued_before_validation {keys : List Nat} {reserve : Nat → Reservation} {delay : Nat}
    {a : Attempt} (seen : issued keys reserve delay a) : a.marker < a.validate := by
  obtain ⟨key, member, tag, _, rfl⟩ := seen
  have bound := marker_le_last reserve keys key member
  exact Nat.lt_succ_of_le (Nat.le_trans bound (Nat.le_add_right _ _))

/-- Only the successful publication and exact readback branches contribute
completion. The map records the last outcome at each slot, including lost replies. -/
inductive Outcome where
  | reserved | unanswered | replaced | compared (equal : Bool)

def held : Outcome → Bool
  | .replaced => true
  | .compared equal => equal
  | .reserved | .unanswered => false

theorem confirmed_slots (ordinary : List (Option Nat)) (fused : List (List (Option Nat)))
    (state : Nat → Outcome)
    (confirmed : (requested ordinary fused).all (fun k => held (state k)) = true)
    (key : Nat) (slot : some key ∈ ordinary ∨ ∃ group ∈ fused, some key ∈ group) :
    state key = .replaced ∨ state key = .compared true := by
  have member : key ∈ requested ordinary fused := by
    unfold requested
    refine List.mem_filterMap.mpr ⟨some key, List.mem_append.mpr ?_, rfl⟩
    rcases slot with plain | component
    · exact Or.inl plain
    · exact Or.inr (List.mem_flatten.mpr component)
  have ok : held (state key) = true := List.all_eq_true.mp confirmed key member
  cases h : state key with
  | compared equal => cases equal <;> simp [h, held] at ok ⊢
  | _ => simp [h, held] at ok ⊢

theorem partial_fused_refuses :
    (requested [some 1, some 1] [[none, some 2]]).all
      (fun k => held (if k = 1 then .replaced else .unanswered)) = false := by decide

/-- The gate after reserve or observing an interrupted reservation. -/
def Authorized (generation floor : Nat → Nat) (a : Attempt) : Prop :=
  generation a.sample = generation a.validate ∧ floor a.validate ≤ a.cut

/-- The same traversal covers a family closure or the expired prefix of a floor raise. -/
def Reached (floor : Nat → Nat) (advance : Nat) (a : Attempt) : Prop :=
  a.touches ∨ a.cut < floor advance

/-- Last observation of this reservation, including revocation by a concurrent pass.
A conditional send can land only against its tag. All versions before the
confirmed removal are erased. No later recreation can supply the old tag. -/
structure Removal (a : Attempt) (done : Nat) (current : Nat → Option Nat)
    (survives : Nat → Prop) where
  removed : Nat
  finished : removed ≤ done
  erased : ∀ t, t < removed → ¬ survives t
  revoked : ∀ t, removed ≤ t → current t ≠ some a.tag

/-- A successful purge CAS increments the generation once. Floor raises
and refused writes preserve it. This also covers a delayed fill response. -/
theorem generation_separates {g : Nat → Nat} {sample advance reply : Nat}
    (monotone : ∀ i j, i ≤ j → g i ≤ g j)
    (rotate : g advance = g (advance - 1) + 1)
    (old : sample < advance) (late : advance ≤ reply) : g sample ≠ g reply := by
  have before := monotone sample (advance - 1) (by omega)
  have after := monotone advance reply late
  omega

theorem no_surviving_fill
    (ordinary : List (Option Nat)) (fused : List (List (Option Nat)))
    (reserve : Nat → Reservation) (delay : Nat) (pages : List (List Nat))
    (generation floor : Nat → Nat) (advance scan done : Nat)
    (current : Attempt → Nat → Option Nat) (survives : Attempt → Nat → Prop)
    (ordered : advance ≤ scan)
    (monotoneFloor : ∀ t, advance ≤ t → floor advance ≤ floor t)
    (generationOrder : ∀ i j, i ≤ j → generation i ≤ generation j)
    (rotation : ∀ a, issued (requested ordinary fused) reserve delay a → a.touches →
      generation advance = generation (advance - 1) + 1)
    (freshMask : ∀ a, issued (requested ordinary fused) reserve delay a → advance ≤ a.sample → ¬ a.touches)
    (continuous : ∀ a, issued (requested ordinary fused) reserve delay a → a.marker < scan →
      a.key ∈ pages.flatten ∨ Nonempty (Removal a done (current a) (survives a)))
    (retired : ∀ a, issued (requested ordinary fused) reserve delay a → a.marker < scan →
      ∀ page ∈ pages, a.key ∈ page → Reached floor advance a →
      Nonempty (Removal a done (current a) (survives a)))
    (a : Attempt) (observed : issued (requested ordinary fused) reserve delay a)
    (allowed : Authorized generation floor a) (hit : Reached floor advance a)
    (land : Nat) (cas : current a land = some a.tag) :
    a.validate < advance ∧ land < done ∧ ¬ survives a land := by
  let actual := issued (requested ordinary fused) reserve delay
  let conflict := fun i => actual i ∧ Authorized generation floor i ∧ Reached floor advance i
  let settled := fun (i : Attempt) => ∀ t, current i t = some i.tag → t < done ∧ ¬ survives i t
  have exclude : ∀ i : Attempt, advance ≤ i.validate → ¬ conflict i := by
    intro i late live
    rcases live with ⟨seen, ⟨same, retained⟩, reaches | expired⟩
    · have old : i.sample < advance := Nat.lt_of_not_ge (fun h => freshMask i seen h reaches)
      exact generation_separates generationOrder (rotation i seen reaches) old late same
    · exact Nat.not_lt_of_ge (Nat.le_trans (monotoneFloor _ late) retained) expired
  have drain : ∀ i : Attempt, i.validate < advance → conflict i → settled i := by
    intro i early live t sent
    have before := Nat.lt_trans (issued_before_validation live.1) (Nat.lt_of_lt_of_le early ordered)
    have removed : Nonempty (Removal i done (current i) (survives i)) := by
      rcases continuous i live.1 before with listed | prior
      · obtain ⟨page, visited, key⟩ := List.mem_flatten.mp listed
        exact retired i live.1 before page visited key live.2.2
      · exact prior
    obtain ⟨receipt⟩ := removed
    have prior : t < receipt.removed := Nat.lt_of_not_ge (fun h => receipt.revoked t h sent)
    exact ⟨Nat.lt_of_lt_of_le prior receipt.finished, receipt.erased t prior⟩
  have result := Logkeeper.Admission.retired (admit := Attempt.validate)
    (conflicts := conflict) (settled := settled) (fence := advance) exclude drain a ⟨observed, allowed, hit⟩
  exact ⟨result.1, result.2 land cas⟩

/-- Validation before announcement lets the scan miss a later payload. -/
theorem precheck_misses : ∃ validate advance scan marker land : Nat,
    validate < advance ∧ advance ≤ scan ∧ scan < marker ∧ marker < land :=
  ⟨0, 1, 2, 3, 4, by decide⟩

/-- A constant placeholder on a content-tagged store reauthorizes the old send. -/
theorem recreated_tag : ∃ old replacement : Nat, (some replacement = some old) ∧
    (∀ fresh : Nat, fresh ≠ old → some fresh ≠ some old) := by
  exact ⟨7, 7, rfl, fun _ different equal => different (Option.some.inj equal)⟩

/-- A request already stale at preflight cannot announce a new marker.
    The second check in Authorized is still needed for a rotation in between. -/
theorem stale_preflight_excludes_reservation {g : Nat → Nat} {sample advance preflight : Nat}
    (monotone : ∀ i j, i ≤ j → g i ≤ g j)
    (rotate : g advance = g (advance - 1) + 1)
    (old : sample < advance) (late : advance ≤ preflight)
    (reserved : Prop) (gate : reserved → g sample = g preflight) : ¬ reserved :=
  fun h => generation_separates monotone rotate old late (gate h)

/-- The late reader's captured dependencies are checked against the masks
    it opened after sampling. This is the freshMask obligation above. -/
theorem late_mask_excludes_hit {Key : Type} (closed captured dependencies : Key → Prop)
    (visible : ∀ key, closed key → captured key)
    (checked : ∀ key, dependencies key → ¬ captured key) :
    ¬ ∃ key, dependencies key ∧ closed key := by
  rintro ⟨key, used, erased⟩
  exact checked key used (visible key erased)

/-- A reader already holding a body has a separate service deadline.
    Purge completion alone says nothing about that deadline. -/
theorem drain_requires_deadline :
    ∃ opened purged handed deadline : Nat,
      opened < purged ∧ purged < handed ∧ handed < deadline :=
  ⟨0, 1, 2, 3, by decide⟩

/-- The nonempty reservation map contributes exactly its keys' positions.
No assumption that they are sorted by cut is required. -/
theorem batch_floor (floor first : Nat) (rest : List Nat) :
    floor ≤ rest.foldl min first ↔ ∀ cut ∈ first :: rest, floor ≤ cut := by
  induction rest generalizing first with
  | nil => simp
  | cons next rest ih =>
    rw [List.foldl_cons, ih]
    simp [Nat.le_min, and_assoc]

/-- Each address spends the same post-reservation observation, even if a
later position was filled first. Confirmation applies this law again. -/
theorem batch_authorized (generation floor : Nat → Nat) (sample validate first : Nat)
    (rest : List Nat) (same : generation sample = generation validate)
    (kept : floor validate ≤ rest.foldl min first)
    (a : Attempt) (issued : a.sample = sample) (checked : a.validate = validate)
    (bound : a.cut ∈ first :: rest) : Authorized generation floor a := by
  unfold Authorized
  rw [issued, checked]
  exact ⟨same, (batch_floor _ _ _).mp kept a.cut bound⟩

/-- After a lost fill reply the retained bytes, if any, must open under the
original address. No receipt is reconstructed from the reservation tag. -/
def redeem {Body : Type} [DecidableEq Body] (expected : Body)
    (before after floor cut : Nat) (loaded : Option Body) : Option Body :=
  if before = after ∧ floor ≤ cut ∧ loaded = some expected then loaded else none

theorem redeem_exact {Body : Type} [DecidableEq Body] (expected : Body)
    (before after floor cut : Nat) (loaded : Option Body) :
    redeem expected before after floor cut loaded = some expected ↔
      before = after ∧ floor ≤ cut ∧ loaded = some expected := by
  unfold redeem
  split
  next valid => exact ⟨fun _ => valid, fun _ => valid.2.2⟩
  next invalid => simp [invalid]

theorem lost_reply_distinguishes_reloads (body : Nat) :
    redeem body 3 3 7 7 none = none ∧
    redeem body 3 3 7 7 (some body) = some body ∧
    redeem body 3 4 7 7 (some body) = none ∧
    redeem body 3 3 8 7 (some body) = none := by
  simp [redeem]

end RTDB.Read.WitnessCustody
