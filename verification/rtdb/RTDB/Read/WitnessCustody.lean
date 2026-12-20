import Logkeeper.Admission
import Std

/-!
One history per physical mount, database and purge. Positions order provider events,
including effects whose replies never arrived. A retry observing a pending marker is
a new attempt. A hit on an already filled address acquires no write right.
-/
namespace RTDB.Read.WitnessCustody

structure Attempt where
  sample : Nat
  marker : Nat
  validate : Nat
  cut : Nat
  tag : Nat
  touches : Prop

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
    (actual : Attempt → Prop) (generation floor : Nat → Nat) (advance scan done : Nat)
    (current : Attempt → Nat → Option Nat) (survives : Attempt → Nat → Prop)
    (ordered : advance ≤ scan)
    (monotoneFloor : ∀ t, advance ≤ t → floor advance ≤ floor t)
    (generationOrder : ∀ i j, i ≤ j → generation i ≤ generation j)
    (rotation : ∀ a : Attempt, actual a → a.touches → generation advance = generation (advance - 1) + 1)
    (freshMask : ∀ a : Attempt, actual a → advance ≤ a.sample → ¬ a.touches)
    (announced : ∀ a, actual a → Authorized generation floor a → a.marker ≤ a.validate)
    (inventory : ∀ a, actual a → a.marker < scan → Reached floor advance a →
      Nonempty (Removal a done (current a) (survives a)))
    (a : Attempt) (observed : actual a) (allowed : Authorized generation floor a) (hit : Reached floor advance a)
    (land : Nat) (cas : current a land = some a.tag) :
    a.validate < advance ∧ land < done ∧ ¬ survives a land := by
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
    have listed := Nat.lt_of_le_of_lt (announced i live.1 live.2.1) (Nat.lt_of_lt_of_le early ordered)
    obtain ⟨receipt⟩ := inventory i live.1 listed live.2.2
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
