import RTDB.Read.AlignedFrame
import RTDB.Query.MemoryAdmission
import RTDB.Core.ClosedAdmission
import Std

/-!
One history per physical mount, database and purge. Positions order provider events,
including effects whose replies never arrived. A retry observing a pending marker is
a new attempt. A hit on an already filled address acquires no write right.
-/
namespace RTDB.Read.WitnessCustody

/-- The nonce prefix orders marker generations. A lost comparison or a
newer owner gives no send authority. A fresh replacement spends a new tag. -/
def resume (sample marker old : Nat) (replacement : Option Nat) : Option Nat :=
  if marker = sample then some old else if marker < sample then replacement else none

theorem resume_after_rotation (sample marker old : Nat) (replacement : Option Nat)
    (changed : marker ≠ sample) (fresh : replacement ≠ some old) :
    resume sample marker old replacement ≠ some old := by
  unfold resume
  rw [ite_eq_right changed]
  split <;> simp [fresh]

inductive MarkerRead where
  | created (tag : Nat)
  | pending (generation tag : Nat) (replacement : Option Nat)
  | absentOrBody

def MarkerRead.authority (generation : Nat) : MarkerRead → Option Nat
  | .created tag => some tag
  | .pending seen tag reply => resume generation seen tag reply
  | .absentOrBody => none

structure Reservation where
  sample : Nat
  marker : Nat
  cut : Nat
  observation : MarkerRead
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
def issued (generation : Nat → Nat) (keys : List Nat) (reserve : Nat → Reservation) (delay : Nat) (a : Attempt) : Prop :=
  ∃ key ∈ keys, ∃ tag, MarkerRead.authority (generation (reserve key).sample) (reserve key).observation = some tag ∧
    a = ⟨reserve key, key, tag, lastMarker reserve keys + delay + 1⟩

theorem issued_before_validation {generation : Nat → Nat} {keys : List Nat} {reserve : Nat → Reservation} {delay : Nat}
    {a : Attempt} (seen : issued generation keys reserve delay a) : a.marker < a.validate := by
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

/-- A listed address can be skipped only with a clean authenticated body
(or outside the expired prefix in a floor-only pass). Missing bytes, torn
records and pending markers receive no such exemption. An unanswered erase
does not contribute a retirement event. -/
structure Visit where
  key : Nat
  observation : Option Bool
  removed : Option Nat

/-- Only an explicit negative selector result permits retention. A prefix-only
pass has the empty selector. Unknown provider errors abort before completion. -/
def Visit.clean (v : Visit) : Bool := v.observation == some false

def sweep (floor : Nat) (cutOf : Nat → Nat) : List Visit → Option (List (Nat × Nat))
  | [] => some []
  | v :: vs =>
    if floor ≤ cutOf v.key ∧ v.clean = true then
      sweep floor cutOf vs
    else
      v.removed.bind fun t => (sweep floor cutOf vs).map fun rest => (v.key, t) :: rest

theorem swept_address (floor : Nat) (cutOf : Nat → Nat) (vs : List Visit)
    (receipts : List (Nat × Nat)) (complete : sweep floor cutOf vs = some receipts)
    (v : Visit) (listed : v ∈ vs) (required : cutOf v.key < floor ∨ v.clean = false) :
    ∃ atTime, (v.key, atTime) ∈ receipts := by
  induction vs generalizing receipts with
  | nil => simp at listed
  | cons w rest ih =>
    by_cases keep : floor ≤ cutOf w.key ∧ w.clean = true
    · rw [sweep, ite_eq_left keep] at complete
      rcases List.mem_cons.mp listed with rfl | tail
      · rcases required with expired | dirty
        · exact False.elim (Nat.not_lt_of_ge keep.1 expired)
        · simp [dirty] at keep
      · exact ih receipts complete tail
    · rw [sweep, ite_eq_right keep] at complete
      cases h : w.removed with
      | none => simp [h] at complete
      | some atTime =>
        cases hs : sweep floor cutOf rest with
        | none => simp [h, hs] at complete
        | some tail =>
          have eq : (w.key, atTime) :: tail = receipts := by
            simpa [h, hs] using complete
          rw [← eq]
          rcases List.mem_cons.mp listed with rfl | member
          · exact ⟨atTime, List.mem_cons_self⟩
          · obtain ⟨t, seen⟩ := ih tail hs member
            exact ⟨t, List.mem_cons_of_mem _ seen⟩

theorem interrupted_sweep :
    sweep 7 id [⟨7, some false, none⟩, ⟨8, none, none⟩] = none ∧
    sweep 7 id [⟨7, some false, none⟩, ⟨8, some true, some 12⟩] = some [(8, 12)] ∧
    sweep 8 id [⟨7, some false, none⟩] = none := by decide

/-- A successful purge CAS increments the generation once. Floor raises
and refused writes preserve it. This also covers a delayed fill response. -/
theorem generation_separates {g : Nat → Nat} {sample advance reply : Nat}
    (monotone : ∀ i j, i ≤ j → g i ≤ g j)
    (rotate : g advance = g (advance - 1) + 1)
    (old : sample < advance) (late : advance ≤ reply) : g sample ≠ g reply := by
  have before := monotone sample (advance - 1) (by omega)
  have after := monotone advance reply late
  omega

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

/-- The first fence can only refuse. A still-open cut needs a fresh
post-read fence even if a later capture restored the identical bytes. -/
theorem expired_before_fetch {Body : Type} [DecidableEq Body] (expected : Body)
    (before after first last cut : Nat) (loaded : Option Body)
    (monotone : first ≤ last) (ended : cut < first) :
    redeem expected before after last cut loaded = none := by
  have expired : ¬ last ≤ cut := by omega
  simp [redeem, expired]

theorem same_cut_refill {Body : Type} [DecidableEq Body] (expected : Body)
    {g : Nat → Nat} {sample advance reply : Nat}
    (monotone : ∀ i j, i ≤ j → g i ≤ g j)
    (rotate : g advance = g (advance - 1) + 1)
    (old : sample < advance) (late : advance ≤ reply) (floor cut : Nat) (kept : floor ≤ cut) :
    redeem expected (g sample) (g reply) floor cut (some expected) = none ∧
    redeem expected (g reply) (g reply) floor cut (some expected) = some expected := by
  have changed := generation_separates monotone rotate old late
  exact ⟨by simp [redeem, changed], (redeem_exact _ _ _ _ _ _).mpr ⟨rfl, kept, rfl⟩⟩

/-- Specialize to the occurrence supplying the fresh read, not an arbitrary
earlier fill of equal bytes. A successful read must still have that occurrence.
A later independent clean capture is judged on its own send. -/
theorem retired_redeem {Body : Type} [DecidableEq Body] (expected : Body)
    (before after floor cut : Nat) (loaded : Option Body)
    (a : Attempt) (advance done land : Nat) (survives : Attempt → Nat → Prop)
    (settled : a.validate < advance ∧ land < done ∧ ¬ survives a land)
    (fresh : loaded = some expected → survives a land) :
    redeem expected before after floor cut loaded = none := by
  have missing : loaded ≠ some expected := fun h => settled.2.2 (fresh h)
  simp [redeem, missing]

theorem no_surviving_fill
    (ordinary : List (Option Nat)) (fused : List (List (Option Nat)))
    (reserve : Nat → Reservation) (delay : Nat) (pages : List (List Visit))
    (generation floor : Nat → Nat) (advance scan done : Nat)
    (current : Attempt → Nat → Option Nat) (survives : Attempt → Nat → Prop)
    (ordered : advance ≤ scan)
    (monotoneFloor : ∀ t, advance ≤ t → floor advance ≤ floor t)
    (generationOrder : ∀ i j, i ≤ j → generation i ≤ generation j)
    (rotation : ∀ a, issued generation (requested ordinary fused) reserve delay a → a.touches →
      generation advance = generation (advance - 1) + 1)
    (freshMask : ∀ a, issued generation (requested ordinary fused) reserve delay a → advance ≤ a.sample → ¬ a.touches)
    (cutOf : Nat → Nat) (receipts : List (Nat × Nat)) (removed : Nat → Nat → Prop)
    (complete : sweep (floor advance) cutOf pages.flatten = some receipts)
    (address : ∀ a, issued generation (requested ordinary fused) reserve delay a → cutOf a.key = a.cut)
    (authenticated : ∀ a, issued generation (requested ordinary fused) reserve delay a →
      ∀ v ∈ pages.flatten, v.key = a.key → v.clean = true → ¬ a.touches)
    (continuous : ∀ a, issued generation (requested ordinary fused) reserve delay a → a.marker < scan →
      (∃ v ∈ pages.flatten, v.key = a.key) ∨
      ∃ t, a.marker < t ∧ t ≤ done ∧ removed a.key t)
    (provider : ∀ k t, (k, t) ∈ receipts → scan ≤ t ∧ t ≤ done ∧ removed k t)
    (erased : ∀ (i : Attempt) r, removed i.key r → ∀ t, t < r → ¬ survives i t)
    (revoked : ∀ (i : Attempt) r, issued generation (requested ordinary fused) reserve delay i → removed i.key r → i.marker < r → ∀ t, r ≤ t → current i t ≠ some i.tag)
    (a : Attempt) (observed : issued generation (requested ordinary fused) reserve delay a)
    (allowed : Authorized generation floor a) (hit : Reached floor advance a)
    (land : Nat) (cas : current a land = some a.tag) :
    (a.validate < advance ∧ land < done ∧ ¬ survives a land) ∧
    ∀ (Body : Type) [DecidableEq Body] (expected : Body) (before after : Nat) (loaded : Option Body),
      (loaded = some expected → survives a land) →
      redeem expected (generation before) (generation after) (floor after) a.cut loaded = none := by
  let actual := issued generation (requested ordinary fused) reserve delay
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
    have event : ∃ r, i.marker < r ∧ r ≤ done ∧ removed i.key r := by
      rcases continuous i live.1 before with ⟨v, listed, same⟩ | prior
      · have need : cutOf v.key < floor advance ∨ v.clean = false := by
          rcases live.2.2 with hit | expired
          · exact Or.inr (Bool.eq_false_iff.mpr (fun clean => authenticated i live.1 v listed same clean hit))
          · rw [same, address i live.1]
            exact Or.inl expired
        obtain ⟨r, receipt⟩ := swept_address _ _ _ _ complete v listed need
        rw [same] at receipt
        obtain ⟨afterScan, finished, physical⟩ := provider _ _ receipt
        exact ⟨r, Nat.lt_of_lt_of_le before afterScan, finished, physical⟩
      · exact prior
    obtain ⟨r, afterMarker, finished, physical⟩ := event
    have prior : t < r := Nat.lt_of_not_ge (fun h => revoked i r live.1 physical afterMarker t h sent)
    exact ⟨Nat.lt_of_lt_of_le prior finished, erased i r physical t prior⟩
  have result := RTDB.Core.ClosedAdmission.retired (admit := Attempt.validate)
    (conflicts := conflict) (settled := settled) (fence := advance) exclude drain a ⟨observed, allowed, hit⟩
  have settledFill : a.validate < advance ∧ land < done ∧ ¬ survives a land :=
    ⟨result.1, result.2 land cas⟩
  refine ⟨settledFill, ?_⟩
  intro Body inst expected before after loaded fresh
  exact retired_redeem expected _ _ _ _ loaded a advance done land survives settledFill fresh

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

theorem lost_reply_distinguishes_reloads (body : Nat) :
    redeem body 3 3 7 7 none = none ∧
    redeem body 3 3 7 7 (some body) = some body ∧
    redeem body 3 4 7 7 (some body) = none ∧
    redeem body 3 3 8 7 (some body) = none := by
  simp [redeem]

namespace BinaryPage

open RTDB.Read.AlignedFrame

/-- Only cells exposed by the ordinary projection are available here.
A missing, null or nonbinary cell has no binary observation. -/
inductive Origin where
  | staged
  | committed (database : Option Bytes) (position : Nat)

structure Hit where
  id : Bytes
  place : Bytes
  binary : String → Option Bytes
  origin : Origin

def cell (column : String) (hit : Hit) : Option Row :=
  match hit.origin, hit.binary column with
  | .committed none position, some value => some ⟨hit.id, value, hit.place, position⟩
  | _, _ => none

/-- All-or-nothing iteration after the ordinary query slot, row shape and
declared binary column have been selected. No skipping on late refusal. -/
def project (column : String) : List Hit → Option (List Row)
  | [] => some []
  | hit :: rest =>
    match cell column hit with
    | none => none
    | some row => (project column rest).map (row :: ·)

/-- Compare with independent per-occurrence observations, including
duplicates. Equality of sets or a successful prefix would not suffice. -/
theorem project_exact (column : String) (hits : List Hit) (rows : List Row) :
    project column hits = some rows ↔ hits.map (cell column) = rows.map some := by
  induction hits generalizing rows with
  | nil => cases rows <;> simp [project]
  | cons hit rest ih =>
    cases h : cell column hit with
    | none => cases rows <;> simp [project, h]
    | some row =>
      cases rows with
      | nil => cases e : project column rest <;> simp [project, h, e]
      | cons first tail =>
        rw [List.map_cons, List.map_cons, List.cons.injEq, ← ih tail]
        cases e : project column rest <;> simp [project, h, e]

/-- Supply the same ordinary context to every later observer, including
the query slot, table, cut, cursor and exact optional erasure witness.
The codec provides no replacement for a missing witness. -/
theorem borrowed_observation {Context Result : Type} (context : Context)
    (observe : Context → String → List (Option Row) → Result)
    (column : String) (hits : List Hit) (rows : List Row) (base : Nat)
    (built : project column hits = some rows) (aligned : base % 8 = 0) (fits : Fits rows) :
    (decode base (encode rows)).map (fun decoded => observe context column (decoded.map some)) =
      some (observe context column (hits.map (cell column))) := by
  rw [roundtrip rows base aligned fits, (project_exact column hits rows).mp built] <;> rfl

/-- Select once by request ordinal. All fields outside the binary cells
come from that slot, even if a different slot projects to identical bytes. -/
theorem selected_slot {Answer Result : Type} (answers : List Answer) (query : Nat)
    (hits : Answer → List Hit) (column : String) (rows : List Row) (base : Nat)
    (observe : Nat → Answer → String → List (Option Row) → Result)
    (built : (answers[query]?).bind (fun a => project column (hits a)) = some rows)
    (aligned : base % 8 = 0) (fits : Fits rows) :
    (answers[query]?).bind (fun a => (decode base (encode rows)).map
      (fun decoded => observe query a column (decoded.map some))) =
    (answers[query]?).map (fun a => observe query a column ((hits a).map (cell column))) := by
  cases selected : answers[query]? with
  | none => simp [selected] at built
  | some answer =>
    rw [selected] at built
    exact borrowed_observation answer (observe query) column (hits answer) rows base built aligned fits

/-- For a successfully projected ordinary answer, even a rejecting visitor
sees exactly the original occurrences. Losing the handle or the enclosing
read permission suppresses the entire observation. -/
theorem leased_observation {Result : Type} (column : String) (hits : List Hit)
    (rows : List Row) (allocation admission base : Nat)
    (events : List (Nat × Lease.Event)) (handle : Nat × Nat) (permit : Option Nat)
    (observe : List (Option Row) → Option Result)
    (built : project column hits = some rows) (aligned : base % 8 = 0) (fits : Fits rows) :
    (Lease.access ⟨allocation, admission, base, encode rows⟩ events handle permit).bind
        (fun decoded => observe (decoded.map some)) =
      if handle.1 = allocation ∧ handle.2 ∈ (Lease.run allocation Lease.initial events).live ∧
          permit = some admission then observe (hits.map (cell column)) else none := by
  rw [Lease.access_project _ _ _ _ _ _ _ _ aligned fits, (project_exact _ _ _).mp built]

/-- At witness redemption the generation comparison remains necessary
even if a cloned transport still carries an identical page. This is a
condition on reuse, never a claim that the byte visitor performs an I/O. -/
theorem late_fill {Body : Type} [DecidableEq Body] (expected : Body)
    {g : Nat → Nat} {sample advance reply : Nat}
    (monotone : ∀ i j, i ≤ j → g i ≤ g j)
    (rotate : g advance = g (advance - 1) + 1)
    (old : sample < advance) (late : advance ≤ reply)
    (floor cut : Nat) (loaded : Option Body) (b : Lease.Backing)
    (events : List (Nat × Lease.Event)) (handle : Nat × Nat) (permit : Option Nat) :
    (redeem expected (g sample) (g reply) floor cut loaded).bind
      (fun _ => Lease.access b events handle permit) = none := by
  simp [redeem, generation_separates monotone rotate old late]

-- The selected cell need not contain the label, expiry or erasure units.
-- Evaluate admission on the full resolved winner, even for equal cells.
variable {Winner : Type} (allow : Winner → Bool) (hit : Winner → Hit)

def copied (column : String) (winners : List Winner) : Option (List Row) :=
  (winners.map (fun w => (allow w, cell column (hit w)))).foldr
    (fun pair (tail : Option (List Row)) =>
      if pair.1 then pair.2.bind (fun row => tail.map (row :: ·)) else tail)
    (some [])

/-- Selection before projection can skip even an unrepresentable hidden
winner. The input order is already resolved, so rejection cannot reveal
an older put. Neither strategy can skip an admitted null. -/
theorem copy_after_selection (column : String) (winners : List Winner) :
    project column ((winners.filter allow).map hit) = copied allow hit column winners := by
  unfold copied
  induction winners with
  | nil => rfl
  | cons w rest ih =>
    cases a : allow w <;> cases c : cell column (hit w) <;>
      simp [List.filter, a, project, c, ih]

theorem selected_observation {Context Result : Type} (context : Context)
    (observe : Context → String → List (Option Row) → Result)
    (column : String) (winners : List Winner) (rows : List Row) (base : Nat)
    (owned : copied allow hit column winners = some rows) (aligned : base % 8 = 0) (fits : Fits rows) :
    (decode base (encode rows)).map (fun decoded => observe context column (decoded.map some)) =
      some (observe context column (((winners.filter allow).map hit).map (cell column))) :=
  borrowed_observation context observe column _ rows base
    ((copy_after_selection allow hit column winners).trans owned) aligned fits

/-- A late null or absent cell refuses the entire projection.
A present zero-length binary cell contributes an occurrence. -/
theorem null_is_not_empty (column : String) (prior : List Hit) (key place : Bytes) (pos : Nat) :
    project column (prior ++ [⟨key, place, fun _ => none, .committed none pos⟩]) = none ∧
    project column [⟨key, place, fun _ => some [], .committed none pos⟩] =
      some [⟨key, [], place, pos⟩] := by
  refine ⟨?_, rfl⟩
  induction prior with
  | nil => rfl
  | cons h rest ih => cases c : cell column h <;> simp [project, c, ih]

theorem late_foreign_refuses (column : String) (prior : List Hit)
    (key place database value : Bytes) (position : Nat) :
    project column (prior ++ [⟨key, place, fun _ => some value,
      .committed (some database) position⟩]) = none := by
  induction prior with
  | nil => rfl
  | cons hit rest ih => cases h : cell column hit <;> simp [project, h, ih]

/-- Even the entire encoded list cannot decide a subsequent unit closure.
The second history examined a successor in a separate unit before stopping. -/
theorem lookahead_not_recoverable (rows : List Row) (returned successor : Bytes)
    (distinct : successor ≠ returned) :
    ¬ ∃ closed : Bytes → Prop,
      (closed (encode rows) ↔ successor ∈ [returned]) ∧
      (closed (encode rows) ↔ successor ∈ [returned, successor]) := by
  rintro ⟨closed, terminal, more⟩
  exact distinct (by simpa using terminal.mp (more.mpr (by simp)))

end BinaryPage

namespace Response

open RTDB.Query.MemoryAdmission

/-- One successful scan admission per occurrence. The identity is the
issuance, never a content address. The deadline fences use, not ownership. -/
structure Reader where
  issuance : Nat
  charge : Nat
  deadline : Nat

/-- Cancellation or exhaustion removes only the stream being dropped.
The list is one shared allocation's remaining reader references. -/
def release (issuance : Nat) (live : List Reader) : List Reader :=
  live.filter fun r => r.issuance != issuance

def resident (backing : Nat) (live : List Reader) : Nat :=
  (if live.isEmpty then 0 else backing) + (live.map Reader.charge).sum

theorem release_exact (i : Nat) (live : List Reader) (r : Reader) :
    r ∈ release i live ↔ r ∈ live ∧ r.issuance ≠ i := by
  simp [release]

theorem last_reference (i : Nat) (live : List Reader) :
    release i live = [] ↔ ∀ r ∈ live, r.issuance = i := by
  constructor
  · intro empty r member
    by_cases same : r.issuance = i
    · exact same
    · have survivor := (release_exact i live r).mpr ⟨member, same⟩
      simp [empty] at survivor
  · intro only
    cases h : release i live with
    | nil => rfl
    | cons r tail =>
      have survivor := (release_exact i live r).mp (by rw [h]; simp)
      exact (survivor.2 (only r survivor.1)).elim

/-- A replacement or expiry cannot pay for a stalled reader. Compare the
next ordinary opening at a two-slot gate before and after cancelling one
of two readers, and the remaining bytes before and after the last drop. -/
theorem stalled_reader (backing paid deadline now : Nat) :
    let a : Reader := ⟨0, paid, deadline⟩
    let b : Reader := ⟨1, paid, deadline⟩
    let live := [a, b]
    let stalled := release 0 live
    resident backing live = backing + (paid + paid) ∧
    resident backing stalled = backing + paid ∧
    resident backing (release 1 stalled) = 0 ∧
    openScan now none (some (2 - live.length)) = .saturated ∧
    openScan now none (some (2 - stalled.length)) = .proceed ∧
    openScan deadline (some b.deadline) (some (2 - stalled.length)) = .expired := by
  simp [release, resident, openScan, List.filter_cons]

end Response

end RTDB.Read.WitnessCustody
