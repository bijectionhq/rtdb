import Std

/-!
SHARD-v1 placement: a `Place` folds into the placement map (SHARD-v1 §1 Placement and Epoch, V3, V9, §9 stage 1).

Source, bound in `shells/shard-placement.json`:
- `fold-persisted/src/history/shard_placement.rs`:
  - `ShardPlacement::place(places, shard, epoch, at)` refuses `at <= version` and, for a shard other than home, an
    epoch below the shard's current one. It then works on a copy `next` of `ranges`: for each range of `places`, `Home`
    is skipped for home and refused for any other shard, a prefix range `[start, end)` with `start >= end` is refused,
    and otherwise `carve(next, start, end)` removes `[start, end)` from every range it overlaps, keeping each one's
    parts outside it, and a shard other than home is inserted at `start`. Only once every range passed does it store
    `next`, set the shard's epoch (not home's), and set `version = at`, so a refusal leaves the map as it was.
  - `owner(place)` reads the range with the greatest start at or below the prefix and answers its shard where the
    prefix lies below its end, else home.
  - `is_absent` holds of the default map, and `FoldMeta` skips serializing the map while it holds.
- `fold-persisted/src/meta/fold_meta.rs` folds `PlaceShard` through `place`; `tx/src/replay.rs` folds a `Place` through
  `place_effect` at the frame's version. The refusal of every other reserved kind is `RTDB.Writer.ShardRecords`.

`ranges` is a `BTreeMap` keyed by start, modelled as the list of its entries; prefixes and versions are naturals, a
range's end is its `end.map_or(TOP, ..)`, and home is shard 0 (`ShardId::HOME`).
-/

namespace RTDB.Multi.ShardPlacement

open Classical

noncomputable section

/-- One entry of `ranges`: `ranges[start] = (stop, shard)`. -/
structure Range where
  start : Nat
  stop : Nat
  shard : Nat

/-- A range of a `Place` record. -/
inductive Placed where
  | home
  | prefixes (start stop : Nat)

def covers (r : Range) (p : Nat) : Prop := r.start ≤ p ∧ p < r.stop

/-- Shard `k` owns prefix `p` through some range. -/
def owns (rs : List Range) (p k : Nat) : Prop := ∃ r ∈ rs, covers r p ∧ r.shard = k

/-- The ranges are pairwise disjoint: two ranges covering one prefix are one entry. -/
def Separate (rs : List Range) : Prop :=
  ∀ r₁ ∈ rs, ∀ r₂ ∈ rs, ∀ p, covers r₁ p → covers r₂ p → r₁ = r₂

/-- Every range is nonempty. -/
def Proper (rs : List Range) : Prop := ∀ r ∈ rs, r.start < r.stop

/-- What `carve` leaves of one range: its parts outside `[s, e)` where it overlaps it, else the range. -/
def out (s e : Nat) (r : Range) : List Range :=
  if r.start < e ∧ s < r.stop then
    (if r.start < s then [⟨r.start, s, r.shard⟩] else []) ++ (if e < r.stop then [⟨e, r.stop, r.shard⟩] else [])
  else [r]

/-- `carve(ranges, s, e)`. -/
def carve : List Range → Nat → Nat → List Range
  | [], _, _ => []
  | r :: rs, s, e => out s e r ++ carve rs s e

/-- `next.insert(start, (end, shard))` for a shard other than home. -/
def inserted (s e shard : Nat) : List Range := if shard = 0 then [] else [⟨s, e, shard⟩]

/-- One prefix range of a `Place`: carve it, then give it to the shard. -/
def step (acc : List Range) (s e shard : Nat) : List Range := carve acc s e ++ inserted s e shard

inductive Refusal where
  | order
  | staleEpoch
  | homeStaysWithHome
  | emptyRange

/-- `place`'s loop over `places`, on the copy `next`. -/
def placeAll (shard : Nat) : List Placed → List Range → Except Refusal (List Range)
  | [], acc => .ok acc
  | .home :: rest, acc => if shard = 0 then placeAll shard rest acc else .error .homeStaysWithHome
  | .prefixes s e :: rest, acc => if e ≤ s then .error .emptyRange else placeAll shard rest (step acc s e shard)

/-- Prefix `p` lies in a prefix range of `places`. -/
def inPlaces : List Placed → Nat → Prop
  | [], _ => False
  | .home :: rest, p => inPlaces rest p
  | .prefixes s e :: rest, p => (s ≤ p ∧ p < e) ∨ inPlaces rest p

/-- A range of `places` that `place` refuses. -/
def bad (shard : Nat) : Placed → Prop
  | .home => shard ≠ 0
  | .prefixes s e => e ≤ s

/-- `ShardPlacement`'s `version`, `ranges` and `epochs`. -/
structure Placement where
  version : Nat
  ranges : List Range
  epochs : Nat → Option Nat

/-- `ShardPlacement::place(places, shard, epoch, ver)`. -/
def place (m : Placement) (places : List Placed) (shard epoch ver : Nat) : Except Refusal Placement :=
  if ver ≤ m.version then .error .order
  else if shard ≠ 0 ∧ ∃ cur, m.epochs shard = some cur ∧ epoch < cur then .error .staleEpoch
  else match placeAll shard places m.ranges with
    | .error refused => .error refused
    | .ok ranges => .ok ⟨ver, ranges, if shard = 0 then m.epochs else fun k => if k = shard then some epoch else m.epochs k⟩

theorem mem_out {s e : Nat} {r r' : Range} (h : r' ∈ out s e r) :
    (r.start < e ∧ s < r.stop ∧
      ((r.start < s ∧ r' = ⟨r.start, s, r.shard⟩) ∨ (e < r.stop ∧ r' = ⟨e, r.stop, r.shard⟩))) ∨
    (¬ (r.start < e ∧ s < r.stop) ∧ r' = r) := by
  unfold out at h
  by_cases ho : r.start < e ∧ s < r.stop
  · rw [ite_eq_left ho] at h
    refine Or.inl ⟨ho.1, ho.2, ?_⟩
    rcases List.mem_append.mp h with h | h
    · by_cases h1 : r.start < s
      · rw [ite_eq_left h1, List.mem_singleton] at h
        exact Or.inl ⟨h1, h⟩
      · rw [ite_eq_right h1] at h
        exact absurd h (by simp)
    · by_cases h2 : e < r.stop
      · rw [ite_eq_left h2, List.mem_singleton] at h
        exact Or.inr ⟨h2, h⟩
      · rw [ite_eq_right h2] at h
        exact absurd h (by simp)
  · rw [ite_eq_right ho, List.mem_singleton] at h
    exact Or.inr ⟨ho, h⟩

theorem out_sub {s e : Nat} {r r' : Range} (h : r' ∈ out s e r) :
    r'.shard = r.shard ∧ ∀ p, covers r' p → covers r p ∧ ¬ (s ≤ p ∧ p < e) := by
  rcases mem_out h with ⟨ha, hb, ⟨hl, rfl⟩ | ⟨hl, rfl⟩⟩ | ⟨ho, rfl⟩
  · refine ⟨rfl, fun p hp => ?_⟩
    simp only [covers] at hp ⊢
    omega
  · refine ⟨rfl, fun p hp => ?_⟩
    simp only [covers] at hp ⊢
    omega
  · refine ⟨rfl, fun p hp => ?_⟩
    simp only [covers] at hp ⊢
    omega

theorem out_complete {s e p : Nat} {r : Range} (hc : covers r p) (hn : ¬ (s ≤ p ∧ p < e)) :
    ∃ r' ∈ out s e r, r'.shard = r.shard ∧ covers r' p := by
  unfold covers at hc
  unfold out
  by_cases ho : r.start < e ∧ s < r.stop
  · rw [ite_eq_left ho]
    by_cases hp : p < s
    · have h1 : r.start < s := by omega
      refine ⟨⟨r.start, s, r.shard⟩, List.mem_append.mpr (Or.inl ?_), rfl, ?_⟩
      · rw [ite_eq_left h1]
        exact List.mem_singleton.mpr rfl
      · simp only [covers]
        omega
    · have h2 : e < r.stop := by omega
      refine ⟨⟨e, r.stop, r.shard⟩, List.mem_append.mpr (Or.inr ?_), rfl, ?_⟩
      · rw [ite_eq_left h2]
        exact List.mem_singleton.mpr rfl
      · simp only [covers]
        omega
  · rw [ite_eq_right ho]
    exact ⟨r, List.mem_singleton.mpr rfl, rfl, hc⟩

theorem out_unique {s e p : Nat} {r r₁ r₂ : Range} (hse : s < e) (h₁ : r₁ ∈ out s e r) (h₂ : r₂ ∈ out s e r)
    (c₁ : covers r₁ p) (c₂ : covers r₂ p) : r₁ = r₂ := by
  rcases mem_out h₁ with ⟨a₁, b₁, ⟨x₁, rfl⟩ | ⟨x₁, rfl⟩⟩ | ⟨o₁, rfl⟩ <;>
    rcases mem_out h₂ with ⟨a₂, b₂, ⟨x₂, rfl⟩ | ⟨x₂, rfl⟩⟩ | ⟨o₂, rfl⟩ <;>
    simp only [covers] at c₁ c₂ <;>
    first
    | rfl
    | omega

theorem mem_carve {rs : List Range} {s e : Nat} {r' : Range} : r' ∈ carve rs s e ↔ ∃ r ∈ rs, r' ∈ out s e r := by
  induction rs with
  | nil => simp [carve]
  | cons r rs ih =>
    show r' ∈ out s e r ++ carve rs s e ↔ _
    constructor
    · intro h
      rcases List.mem_append.mp h with h | h
      · exact ⟨r, List.mem_cons.mpr (Or.inl rfl), h⟩
      · obtain ⟨r0, m0, o0⟩ := ih.mp h
        exact ⟨r0, List.mem_cons.mpr (Or.inr m0), o0⟩
    · rintro ⟨r0, m0, o0⟩
      rcases List.mem_cons.mp m0 with h | m0
      · rw [h] at o0
        exact List.mem_append.mpr (Or.inl o0)
      · exact List.mem_append.mpr (Or.inr (ih.mpr ⟨r0, m0, o0⟩))

/-- `carve` removes exactly `[s, e)`: a prefix outside it keeps its owner, and no prefix inside it has one. -/
theorem carve_owns {rs : List Range} {s e p k : Nat} :
    owns (carve rs s e) p k ↔ owns rs p k ∧ ¬ (s ≤ p ∧ p < e) := by
  unfold owns
  constructor
  · rintro ⟨r', h, c, sh⟩
    obtain ⟨r, m, o⟩ := mem_carve.mp h
    obtain ⟨hs, hsub⟩ := out_sub o
    obtain ⟨cr, hn⟩ := hsub p c
    exact ⟨⟨r, m, cr, by rw [← hs]; exact sh⟩, hn⟩
  · rintro ⟨⟨r, m, c, sh⟩, hn⟩
    obtain ⟨r', o, hs, c'⟩ := out_complete c hn
    exact ⟨r', mem_carve.mpr ⟨r, m, o⟩, c', by rw [hs]; exact sh⟩

theorem carve_separate {rs : List Range} {s e : Nat} (hse : s < e) (h : Separate rs) : Separate (carve rs s e) := by
  unfold Separate at h ⊢
  intro r₁ m₁ r₂ m₂ p c₁ c₂
  obtain ⟨q₁, n₁, o₁⟩ := mem_carve.mp m₁
  obtain ⟨q₂, n₂, o₂⟩ := mem_carve.mp m₂
  have e₁ := ((out_sub o₁).2 p c₁).1
  have e₂ := ((out_sub o₂).2 p c₂).1
  have hq : q₁ = q₂ := h q₁ n₁ q₂ n₂ p e₁ e₂
  rw [← hq] at o₂
  exact out_unique hse o₁ o₂ c₁ c₂

theorem carve_proper {rs : List Range} {s e : Nat} (h : Proper rs) : Proper (carve rs s e) := by
  unfold Proper at h ⊢
  intro r' m
  obtain ⟨r, n, o⟩ := mem_carve.mp m
  rcases mem_out o with ⟨_, _, ⟨h1, rfl⟩ | ⟨h2, rfl⟩⟩ | ⟨_, rfl⟩
  · exact h1
  · exact h2
  · exact h _ n

theorem owns_append {a b : List Range} {p k : Nat} : owns (a ++ b) p k ↔ owns a p k ∨ owns b p k := by
  unfold owns
  constructor
  · rintro ⟨r, m, c, sh⟩
    rcases List.mem_append.mp m with m | m
    · exact Or.inl ⟨r, m, c, sh⟩
    · exact Or.inr ⟨r, m, c, sh⟩
  · rintro (⟨r, m, c, sh⟩ | ⟨r, m, c, sh⟩)
    · exact ⟨r, List.mem_append.mpr (Or.inl m), c, sh⟩
    · exact ⟨r, List.mem_append.mpr (Or.inr m), c, sh⟩

theorem mem_inserted {s e shard : Nat} {r : Range} (m : r ∈ inserted s e shard) : shard ≠ 0 ∧ r = ⟨s, e, shard⟩ := by
  unfold inserted at m
  by_cases h0 : shard = 0
  · rw [ite_eq_left h0] at m
    exact absurd m (by simp)
  · rw [ite_eq_right h0, List.mem_singleton] at m
    exact ⟨h0, m⟩

theorem inserted_owns {s e shard p k : Nat} :
    owns (inserted s e shard) p k ↔ shard ≠ 0 ∧ s ≤ p ∧ p < e ∧ shard = k := by
  constructor
  · intro h
    unfold owns at h
    obtain ⟨r, m, c, sh⟩ := h
    obtain ⟨h0, hr⟩ := mem_inserted m
    rw [hr] at c sh
    unfold covers at c
    exact ⟨h0, c.1, c.2, sh⟩
  · rintro ⟨h0, h1, h2, sh⟩
    unfold owns inserted
    rw [ite_eq_right h0]
    exact ⟨⟨s, e, shard⟩, List.mem_singleton.mpr rfl, by unfold covers; exact ⟨h1, h2⟩, sh⟩

theorem step_owns {acc : List Range} {s e shard p k : Nat} :
    owns (step acc s e shard) p k ↔
      (owns acc p k ∧ ¬ (s ≤ p ∧ p < e)) ∨ (shard ≠ 0 ∧ s ≤ p ∧ p < e ∧ shard = k) := by
  unfold step
  rw [owns_append, carve_owns, inserted_owns]

theorem step_inside {acc : List Range} {s e shard p k : Nat} (hp : s ≤ p ∧ p < e) :
    owns (step acc s e shard) p k ↔ shard ≠ 0 ∧ k = shard := by
  rw [step_owns]
  constructor
  · rintro (⟨_, hn⟩ | ⟨h0, _, _, hk⟩)
    · exact absurd hp hn
    · exact ⟨h0, hk.symm⟩
  · rintro ⟨h0, hk⟩
    exact Or.inr ⟨h0, hp.1, hp.2, hk.symm⟩

theorem step_outside {acc : List Range} {s e shard p k : Nat} (hp : ¬ (s ≤ p ∧ p < e)) :
    owns (step acc s e shard) p k ↔ owns acc p k := by
  rw [step_owns]
  constructor
  · rintro (⟨h, _⟩ | ⟨_, h1, h2, _⟩)
    · exact h
    · exact absurd ⟨h1, h2⟩ hp
  · intro h
    exact Or.inl ⟨h, hp⟩

theorem step_separate {acc : List Range} {s e shard : Nat} (hse : s < e) (h : Separate acc) :
    Separate (step acc s e shard) := by
  have hc := carve_separate (e := e) hse h
  have hcarved : ∀ r ∈ carve acc s e, ∀ q, covers r q → ¬ (s ≤ q ∧ q < e) := by
    intro r m q c
    obtain ⟨_, _, o⟩ := mem_carve.mp m
    exact ((out_sub o).2 q c).2
  unfold Separate at hc ⊢
  intro r₁ m₁ r₂ m₂ p c₁ c₂
  unfold step at m₁ m₂
  rcases List.mem_append.mp m₁ with m₁ | m₁ <;> rcases List.mem_append.mp m₂ with m₂ | m₂
  · exact hc r₁ m₁ r₂ m₂ p c₁ c₂
  · have hr := (mem_inserted m₂).2
    rw [hr] at c₂
    unfold covers at c₂
    exact ((hcarved r₁ m₁ p c₁) ⟨c₂.1, c₂.2⟩).elim
  · have hr := (mem_inserted m₁).2
    rw [hr] at c₁
    unfold covers at c₁
    exact ((hcarved r₂ m₂ p c₂) ⟨c₁.1, c₁.2⟩).elim
  · rw [(mem_inserted m₁).2, (mem_inserted m₂).2]

theorem step_proper {acc : List Range} {s e shard : Nat} (hse : s < e) (h : Proper acc) :
    Proper (step acc s e shard) := by
  have hc := carve_proper (s := s) (e := e) h
  unfold Proper at hc ⊢
  intro r m
  unfold step at m
  rcases List.mem_append.mp m with m | m
  · exact hc r m
  · rw [(mem_inserted m).2]
    exact hse

/-- The loop: every prefix of `places` ends owned by `shard` (by home where `shard` is home), every other prefix keeps
its owner, and the ranges stay disjoint and nonempty. -/
theorem placeAll_ok {shard : Nat} {places : List Placed} :
    ∀ {acc out : List Range}, placeAll shard places acc = .ok out → Separate acc → Proper acc →
      Separate out ∧ Proper out ∧ ∀ p k,
        (inPlaces places p → (owns out p k ↔ shard ≠ 0 ∧ k = shard)) ∧
        (¬ inPlaces places p → (owns out p k ↔ owns acc p k)) := by
  induction places with
  | nil =>
    intro acc out h hs hp
    simp only [placeAll] at h
    cases h
    refine ⟨hs, hp, fun p k => ⟨fun hin => ?_, fun _ => Iff.rfl⟩⟩
    simp [inPlaces] at hin
  | cons x rest ih =>
    intro acc out h hs hp
    cases x with
    | home =>
      by_cases h0 : shard = 0
      · simp only [placeAll] at h
        rw [ite_eq_left h0] at h
        obtain ⟨s', p', f⟩ := ih h hs hp
        refine ⟨s', p', fun p k => ⟨fun hin => ?_, fun hout => ?_⟩⟩
        · simp only [inPlaces] at hin
          exact (f p k).1 hin
        · simp only [inPlaces] at hout
          exact (f p k).2 hout
      · simp only [placeAll] at h
        rw [ite_eq_right h0] at h
        cases h
    | prefixes s e =>
      by_cases hes : e ≤ s
      · simp only [placeAll] at h
        rw [ite_eq_left hes] at h
        cases h
      · simp only [placeAll] at h
        rw [ite_eq_right hes] at h
        have hse : s < e := by omega
        obtain ⟨s', p', f⟩ := ih h (step_separate hse hs) (step_proper hse hp)
        refine ⟨s', p', fun p k => ⟨fun hin => ?_, fun hout => ?_⟩⟩
        · simp only [inPlaces] at hin
          by_cases hr : inPlaces rest p
          · exact (f p k).1 hr
          · rw [(f p k).2 hr]
            exact step_inside (hin.resolve_right hr)
        · simp only [inPlaces] at hout
          have hr : ¬ inPlaces rest p := fun h' => hout (Or.inr h')
          have hi : ¬ (s ≤ p ∧ p < e) := fun h' => hout (Or.inl h')
          rw [(f p k).2 hr]
          exact step_outside hi

/-- (b) A folded `Place{places, shard, epoch}` at `ver`: the version rises to `ver`, every prefix in `places` is owned by
`shard` (by home where it is home), every other prefix keeps its owner, the ranges stay disjoint and nonempty, the
shard's epoch is `epoch` (home has none), no other shard's epoch changes, and the epoch it replaces is at most
`epoch`. -/
theorem a_place_folds_into_the_placement_map {m m' : Placement} {places : List Placed} {shard epoch ver : Nat}
    (h : place m places shard epoch ver = .ok m') (hs : Separate m.ranges) (hp : Proper m.ranges) :
    m.version < ver ∧ m'.version = ver ∧ Separate m'.ranges ∧ Proper m'.ranges ∧
    (∀ p k, inPlaces places p → (owns m'.ranges p k ↔ shard ≠ 0 ∧ k = shard)) ∧
    (∀ p k, ¬ inPlaces places p → (owns m'.ranges p k ↔ owns m.ranges p k)) ∧
    (shard ≠ 0 → m'.epochs shard = some epoch) ∧
    (shard = 0 → m'.epochs = m.epochs) ∧
    (∀ k, k ≠ shard → m'.epochs k = m.epochs k) ∧
    (shard ≠ 0 → ∀ cur, m.epochs shard = some cur → cur ≤ epoch) := by
  unfold place at h
  by_cases h1 : ver ≤ m.version
  · rw [ite_eq_left h1] at h
    cases h
  rw [ite_eq_right h1] at h
  by_cases h2 : shard ≠ 0 ∧ ∃ cur, m.epochs shard = some cur ∧ epoch < cur
  · rw [ite_eq_left h2] at h
    cases h
  rw [ite_eq_right h2] at h
  cases hr : placeAll shard places m.ranges with
  | error refused => simp [hr] at h
  | ok ranges =>
    simp only [hr] at h
    cases h
    obtain ⟨s', p', f⟩ := placeAll_ok hr hs hp
    refine ⟨(Nat.lt_or_ge m.version ver).resolve_right h1, rfl, s', p', fun p k hin => (f p k).1 hin,
      fun p k hout => (f p k).2 hout, ?_, ?_, ?_, ?_⟩
    · intro h0
      show (if shard = 0 then m.epochs else fun k => if k = shard then some epoch else m.epochs k) shard = some epoch
      rw [ite_eq_right h0]
      simp
    · intro h0
      show (if shard = 0 then m.epochs else fun k => if k = shard then some epoch else m.epochs k) = m.epochs
      rw [ite_eq_left h0]
    · intro k hk
      show (if shard = 0 then m.epochs else fun k => if k = shard then some epoch else m.epochs k) k = m.epochs k
      by_cases h0 : shard = 0
      · rw [ite_eq_left h0]
      · rw [ite_eq_right h0]
        simp [hk]
    · intro h0 cur hc
      exact (Nat.lt_or_ge epoch cur).resolve_left (fun hlt => h2 ⟨h0, cur, hc, hlt⟩)

/-- V9: a folded `Place` never lowers an epoch. -/
theorem epochs_never_fall {m m' : Placement} {places : List Placed} {shard epoch ver : Nat}
    (h : place m places shard epoch ver = .ok m') (hs : Separate m.ranges) (hp : Proper m.ranges)
    (k cur : Nat) (hc : m.epochs k = some cur) : ∃ c, m'.epochs k = some c ∧ cur ≤ c := by
  obtain ⟨_, _, _, _, _, _, he, hz, ho, hmono⟩ := a_place_folds_into_the_placement_map h hs hp
  by_cases hk : k = shard
  · by_cases h0 : shard = 0
    · exact ⟨cur, by rw [hz h0]; exact hc, Nat.le_refl cur⟩
    · rw [hk] at hc ⊢
      exact ⟨epoch, he h0, hmono h0 cur hc⟩
  · exact ⟨cur, by rw [ho k hk]; exact hc, Nat.le_refl cur⟩

/-- `owner` is a function of the map: under disjointness no prefix has two owners, whatever order the ranges were
placed in. -/
theorem an_owner_is_unique {rs : List Range} {p k₁ k₂ : Nat} (hs : Separate rs) (h₁ : owns rs p k₁)
    (h₂ : owns rs p k₂) : k₁ = k₂ := by
  unfold owns at h₁ h₂
  obtain ⟨r₁, m₁, c₁, e₁⟩ := h₁
  obtain ⟨r₂, m₂, c₂, e₂⟩ := h₂
  have heq : r₁ = r₂ := hs r₁ m₁ r₂ m₂ p c₁ c₂
  rw [← e₁, ← e₂, heq]

/-- `owner`'s lookup, the range with the greatest start at or below the prefix, is the range covering it where one
does: under disjointness no other range starts between them. -/
theorem the_covering_range_has_the_greatest_start_at_or_below {rs : List Range} {r : Range} {p : Nat}
    (hs : Separate rs) (hp : Proper rs) (m : r ∈ rs) (c : covers r p) :
    ∀ r' ∈ rs, r'.start ≤ p → r'.start ≤ r.start := by
  intro r' m' hle
  rcases Nat.lt_or_ge r.start r'.start with hlt | hge
  · exfalso
    have hc' : covers r' r'.start := by
      unfold covers
      exact ⟨Nat.le_refl _, hp r' m'⟩
    have hc : covers r r'.start := by
      unfold covers at c ⊢
      exact ⟨Nat.le_of_lt hlt, Nat.lt_of_le_of_lt hle c.2⟩
    have heq : r = r' := hs r m r' m' r'.start hc hc'
    rw [heq] at hlt
    exact Nat.lt_irrefl _ hlt
  · exact hge

theorem placeAll_refuses {shard : Nat} {places : List Placed} :
    ∀ {acc : List Range}, (∃ x ∈ places, bad shard x) → ∃ refused, placeAll shard places acc = .error refused := by
  induction places with
  | nil =>
    rintro acc ⟨x, hx, -⟩
    exact absurd hx (by simp)
  | cons y rest ih =>
    rintro acc ⟨x, hx, hb⟩
    cases y with
    | home =>
      by_cases h0 : shard = 0
      · have hrest : ∃ x ∈ rest, bad shard x := by
          rcases List.mem_cons.mp hx with he | hx'
          · rw [he] at hb
            simp only [bad] at hb
            exact absurd h0 hb
          · exact ⟨x, hx', hb⟩
        obtain ⟨refused, hr⟩ := @ih acc hrest
        refine ⟨refused, ?_⟩
        simp only [placeAll]
        rw [ite_eq_left h0]
        exact hr
      · refine ⟨.homeStaysWithHome, ?_⟩
        simp only [placeAll]
        rw [ite_eq_right h0]
    | prefixes s e =>
      by_cases hes : e ≤ s
      · refine ⟨.emptyRange, ?_⟩
        simp only [placeAll]
        rw [ite_eq_left hes]
      · have hrest : ∃ x ∈ rest, bad shard x := by
          rcases List.mem_cons.mp hx with he | hx'
          · rw [he] at hb
            simp only [bad] at hb
            exact absurd hb hes
          · exact ⟨x, hx', hb⟩
        obtain ⟨refused, hr⟩ := @ih (step acc s e shard) hrest
        refine ⟨refused, ?_⟩
        simp only [placeAll]
        rw [ite_eq_right hes]
        exact hr

/-- (c) A `Place` at or below the map's version is refused. -/
theorem a_place_at_or_below_the_map_s_version_is_refused {m : Placement} {places : List Placed}
    {shard epoch ver : Nat} (h : ver ≤ m.version) : place m places shard epoch ver = .error .order := by
  unfold place
  rw [ite_eq_left h]

/-- (c) V9: a `Place` naming an epoch below the shard's current one is refused. -/
theorem a_lower_epoch_is_refused {m : Placement} {places : List Placed} {shard epoch ver cur : Nat}
    (hv : m.version < ver) (h0 : shard ≠ 0) (hc : m.epochs shard = some cur) (hlt : epoch < cur) :
    place m places shard epoch ver = .error .staleEpoch := by
  unfold place
  have hn : ¬ ver ≤ m.version := fun hle => Nat.lt_irrefl _ (Nat.lt_of_lt_of_le hv hle)
  rw [ite_eq_right hn, ite_eq_left (show shard ≠ 0 ∧ ∃ cur, m.epochs shard = some cur ∧ epoch < cur from ⟨h0, cur, hc, hlt⟩)]

/-- (c) A `Place` giving `Home` to a shard other than home, or naming an empty prefix range, is refused. -/
theorem a_home_or_empty_range_is_refused {m : Placement} {places : List Placed} {shard epoch ver : Nat}
    (hx : ∃ x ∈ places, bad shard x) : ∃ refused, place m places shard epoch ver = .error refused := by
  unfold place
  by_cases h1 : ver ≤ m.version
  · exact ⟨.order, by rw [ite_eq_left h1]⟩
  · rw [ite_eq_right h1]
    by_cases h2 : shard ≠ 0 ∧ ∃ cur, m.epochs shard = some cur ∧ epoch < cur
    · exact ⟨.staleEpoch, by rw [ite_eq_left h2]⟩
    · rw [ite_eq_right h2]
      obtain ⟨refused, hr⟩ := placeAll_refuses (acc := m.ranges) hx
      exact ⟨refused, by simp only [hr]⟩

/-- Control: without `carve`, giving `[5, 15)` to shard 2 over shard 1's `[0, 10)` leaves two ranges covering prefix 5,
so `owner` depends on the order of the ranges. -/
theorem dropping_carve_overlaps_two_ranges : ¬ Separate ([⟨0, 10, 1⟩] ++ inserted 5 15 2) := by
  intro h
  have heq := h ⟨0, 10, 1⟩ (by simp) ⟨5, 15, 2⟩ (by simp [inserted]) 5 (by unfold covers; decide)
    (by unfold covers; decide)
  simp at heq

end

end RTDB.Multi.ShardPlacement
