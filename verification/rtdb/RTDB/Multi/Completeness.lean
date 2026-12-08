import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 V5 (V9, §4, CONVERGENCE R2.2 O-B1): completeness of a shard through a version.

If `Home::completeness(s, v)` answers true at some instant, no frame of shard `s` with a version at or below `v` is
appended to home's log after it:
(a) `s`'s stream already holds a frame at or above `v`, and home appends a stream's frame only above its last (V1); or
(b) `v` is at or below the sequencer's highest taken version, so every later grant lies above `v`, and no version at or
below `v` granted to `s` is still unwritten and unreleased: each was appended, released, passed by a later frame of its
stream (a hole), or dropped by a fence of `s` (V9). Home appends a frame only at a version outstanding for its shard,
so nothing at or below `v` lands.
`ShardReader::complete` answering from the writer's own head (`applied >= v`) is case (a): the writer applies only
frames home appended. A fence lets a dead shard complete through the fence's version: it drops every outstanding
version at or below it. Completeness also waits on open slots and stage-2 lost appends (`slotted`, `below_lost_lease`,
`lost_through`); those only make it answer false more often, and are not modelled.

Production correspondence (`shells/shard-completeness.json`): `rust/crates/writer/src/multi/shard/home.rs`
`ShardPort::completeness for Home` (`complete`), `Home::complete_through`, `Home::take` (`take`), `Home::release`,
`HomeState::passed` (`append`'s filter), `Home::admit_batch` (`append`'s admission), `Home::fence` (`fence`);
`rust/crates/writer/src/multi/sequencer.rs` `Sequencer::{last, took}`; `rust/crates/writer/src/multi/shard/read.rs`
`ShardReader::complete`.
-/

namespace RTDB.Multi.Completeness

/-- Home's state for completeness: the sequencer's highest taken version, each shard's outstanding versions (granted,
unwritten, unreleased) and each stream's last appended version. -/
structure Home where
  last : Nat
  outstanding : Nat → List Nat
  head : Nat → Option Nat

def upd {α : Type} (f : Nat → α) (s : Nat) (a : α) : Nat → α := fun y => if y = s then a else f y

theorem upd_self {α : Type} (f : Nat → α) (s : Nat) (a : α) : upd f s a s = a := by
  simp [upd]

theorem upd_other {α : Type} (f : Nat → α) {s y : Nat} (a : α) (ne : y ≠ s) : upd f s a y = f y := by
  simp [upd, ne]

/-- V1 at home's append: above the stream's last. -/
def above (h : Home) (s w : Nat) : Bool :=
  match h.head s with
  | some hd => decide (hd < w)
  | none => true

inductive Event where
  /-- `Home::take`: versions granted to `s`, each above the sequencer's last (`Sequencer::took`). -/
  | take (s : Nat) (vs : List Nat)
  /-- `Home::append_group` of `s`'s frame at `w` (`admit_batch`, `HomeState::passed`). -/
  | append (s w : Nat)
  /-- `Home::release`. -/
  | release (s : Nat) (vs : List Nat)
  /-- `Home::fence` of `s` by a `Place` at the home version `through`. -/
  | fence (s through : Nat)

def Home.step (h : Home) : Event → Option Home
  | .take s vs =>
    if vs.all (fun x => decide (h.last < x)) = true then
      some ⟨vs.foldr max h.last, upd h.outstanding s (h.outstanding s ++ vs), h.head⟩
    else none
  | .append s w =>
    if above h s w = true ∧ w ∈ h.outstanding s then
      some ⟨h.last, upd h.outstanding s ((h.outstanding s).filter (fun x => decide (w < x))), upd h.head s (some w)⟩
    else none
  | .release s vs =>
    some ⟨h.last, upd h.outstanding s ((h.outstanding s).filter (fun x => decide (x ∉ vs))), h.head⟩
  | .fence s through =>
    if through ≤ h.last then
      some ⟨h.last, upd h.outstanding s ((h.outstanding s).filter (fun x => decide (through < x))), h.head⟩
    else none

def Home.run (h : Home) : List Event → Option Home
  | [] => some h
  | e :: rest =>
    match h.step e with
    | none => none
    | some h' => h'.run rest

def headAtLeast (h : Home) (s v : Nat) : Bool :=
  match h.head s with
  | some hd => decide (v ≤ hd)
  | none => false

/-- `completeness(s, v)`: `streamed || (through <= sequencer.last() && !unwritten)`. -/
def complete (h : Home) (s v : Nat) : Bool :=
  headAtLeast h s v || (decide (v ≤ h.last) && (h.outstanding s).all (fun x => decide (v < x)))

/-- What completeness establishes, and every later step keeps. -/
def Done (h : Home) (s v : Nat) : Prop :=
  (∃ hd, h.head s = some hd ∧ v ≤ hd) ∨ (v ≤ h.last ∧ ∀ x ∈ h.outstanding s, v < x)

theorem le_foldr_max (vs : List Nat) (a : Nat) : a ≤ vs.foldr max a := by
  induction vs with
  | nil => exact Nat.le_refl _
  | cons x rest ih =>
    show a ≤ max x (rest.foldr max a)
    omega

theorem bound_filter (o : Nat → List Nat) (s' s v : Nat) (p : Nat → Bool) (out : ∀ x ∈ o s, v < x) :
    ∀ x ∈ upd o s' ((o s').filter p) s, v < x := by
  intro x hx
  by_cases e : s = s'
  · subst e
    rw [upd_self] at hx
    exact out x (List.mem_of_mem_filter hx)
  · rw [upd_other o _ e] at hx
    exact out x hx

theorem complete_is_done (h : Home) (s v : Nat) (c : complete h s v = true) : Done h s v := by
  unfold complete at c
  simp only [Bool.or_eq_true] at c
  rcases c with a | b
  · left
    unfold headAtLeast at a
    cases hh : h.head s with
    | none => simp [hh] at a
    | some hd =>
      simp only [hh, decide_eq_true_eq] at a
      exact ⟨hd, rfl, a⟩
  · right
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true] at b
    exact b

theorem step_keeps_done {h h' : Home} {e : Event} {s v : Nat} (step : h.step e = some h') (d : Done h s v) :
    Done h' s v := by
  unfold Done at d ⊢
  cases e with
  | take s' vs =>
    simp only [Home.step] at step
    split at step
    · rename_i ok
      cases step
      rcases d with ⟨hd, hh, le⟩ | ⟨le, out⟩
      · exact Or.inl ⟨hd, hh, le⟩
      · right
        refine ⟨Nat.le_trans le (le_foldr_max vs h.last), ?_⟩
        intro x hx
        have hx0 : x ∈ upd h.outstanding s' (h.outstanding s' ++ vs) s := hx
        by_cases e : s = s'
        · subst e
          rw [upd_self] at hx0
          rcases List.mem_append.mp hx0 with old | new
          · exact out x old
          · have bigger : h.last < x := of_decide_eq_true (List.all_eq_true.mp ok x new)
            omega
        · rw [upd_other _ _ e] at hx0
          exact out x hx0
    · cases step
  | append s' w =>
    simp only [Home.step] at step
    split at step
    · rename_i ok
      obtain ⟨ab, mem⟩ := ok
      cases step
      rcases d with ⟨hd, hh, le⟩ | ⟨le, out⟩
      · left
        by_cases e : s = s'
        · rw [← e] at ab
          simp only [above, hh, decide_eq_true_eq] at ab
          refine ⟨w, ?_, by omega⟩
          show upd h.head s' (some w) s = some w
          simp [upd, e]
        · refine ⟨hd, ?_, le⟩
          show upd h.head s' (some w) s = some hd
          rw [upd_other _ _ e]
          exact hh
      · exact Or.inr ⟨le, bound_filter h.outstanding s' s v _ out⟩
    · cases step
  | release s' vs =>
    simp only [Home.step] at step
    cases step
    rcases d with ⟨hd, hh, le⟩ | ⟨le, out⟩
    · exact Or.inl ⟨hd, hh, le⟩
    · exact Or.inr ⟨le, bound_filter h.outstanding s' s v _ out⟩
  | fence s' through =>
    simp only [Home.step] at step
    split at step
    · cases step
      rcases d with ⟨hd, hh, le⟩ | ⟨le, out⟩
      · exact Or.inl ⟨hd, hh, le⟩
      · exact Or.inr ⟨le, bound_filter h.outstanding s' s v _ out⟩
    · cases step

/-- From a completed instant, the stream's next frame lies above `v`: above its last (a), or at a version still
outstanding, all of which lie above `v` (b). -/
theorem a_frame_appended_after_completeness_lies_above (h h' : Home) (s v w : Nat) (d : Done h s v)
    (step : h.step (.append s w) = some h') : v < w := by
  simp only [Home.step] at step
  split at step
  · rename_i ok
    obtain ⟨ab, mem⟩ := ok
    rcases d with ⟨hd, hh, le⟩ | ⟨le, out⟩
    · simp only [above, hh, decide_eq_true_eq] at ab
      omega
    · exact out w mem
  · cases step

theorem done_lasts (s v : Nat) : ∀ (es : List Event) (h h' : Home), Done h s v → h.run es = some h' →
    Done h' s v ∧ ∀ w, Event.append s w ∈ es → v < w := by
  intro es
  induction es with
  | nil =>
    intro h h' d r
    simp only [Home.run] at r
    cases r
    exact ⟨d, fun w hw => by cases hw⟩
  | cons e rest ih =>
    intro h h' d r
    simp only [Home.run] at r
    split at r
    · cases r
    · rename_i mid hs
      obtain ⟨d', later⟩ := ih mid h' (step_keeps_done hs d) r
      refine ⟨d', ?_⟩
      intro w hw
      rcases List.mem_cons.mp hw with first | rest'
      · subst first
        exact a_frame_appended_after_completeness_lies_above h mid s v w d hs
      · exact later w rest'

/-- V5: once `completeness(s, v)` answers true, no frame of `s` at or below `v` is appended after it. -/
theorem no_frame_at_or_below_a_complete_version_lands_later (h h' : Home) (s v : Nat) (c : complete h s v = true)
    (es : List Event) (r : h.run es = some h') : ∀ w, Event.append s w ∈ es → v < w :=
  (done_lasts s v es h h' (complete_is_done h s v c) r).2

/-- `ShardReader::complete` from the writer's own head: the writer applies only frames home appended, so its stream
holds a frame at or above `v`, case (a). -/
theorem a_writer_s_own_head_is_the_streamed_case (h : Home) (s v applied hd : Nat) (head : h.head s = some hd)
    (applies : applied ≤ hd) (reads : v ≤ applied) : Done h s v :=
  Or.inl ⟨hd, head, Nat.le_trans reads applies⟩

/-- A fence at `through` lets a dead shard complete through every version at or below it, whatever it was granted. -/
theorem after_a_fence_a_dead_shard_is_complete_through_it (h h' : Home) (s through v : Nat)
    (step : h.step (.fence s through) = some h') (within : v ≤ through) : Done h' s v := by
  simp only [Home.step] at step
  split at step
  · rename_i held
    cases step
    right
    refine ⟨Nat.le_trans within held, ?_⟩
    intro x hx
    have hx0 : x ∈ upd h.outstanding s ((h.outstanding s).filter (fun x => decide (through < x))) s := hx
    rw [upd_self] at hx0
    have bigger : through < x := of_decide_eq_true (List.mem_filter.mp hx0).2
    omega
  · cases step

/-! ## Controls -/

namespace Controls

def idle : Home := ⟨3, fun _ => [], fun _ => none⟩

/-- Mutation: the `through <= sequencer.last()` conjunct dropped. -/
def completeWithoutLast (h : Home) (s v : Nat) : Bool :=
  headAtLeast h s v || (h.outstanding s).all (fun x => decide (v < x))

theorem dropping_the_sequencer_bound_lets_a_later_grant_land_below :
    completeWithoutLast idle 1 5 = true ∧ complete idle 1 5 = false ∧
      (idle.run [.take 1 [4], .append 1 4]).isSome = true := by
  decide

def granted : Home := ⟨5, fun s => if s = 1 then [4] else [], fun _ => none⟩

/-- Mutation: the fence keeps the old epoch's outstanding versions; a dead shard never completes. -/
def fenceKeeping (h : Home) (s through : Nat) : Option Home := if through ≤ h.last then some h else none

theorem a_fence_without_the_retain_blocks_a_dead_shard :
    ((fenceKeeping granted 1 5).map (fun h => complete h 1 4)) = some false ∧
      ((granted.step (.fence 1 5)).map (fun h => complete h 1 4)) = some true := by
  decide

/-- Mutation: the grant case answered from the stream head only. -/
def completeFromTheHead (h : Home) (s v : Nat) : Bool := headAtLeast h s v

def quiet : Home := ⟨5, fun _ => [], fun _ => none⟩

theorem answering_from_the_head_never_completes_an_idle_shard :
    completeFromTheHead quiet 1 4 = false ∧ complete quiet 1 4 = true := by
  decide

end Controls

end RTDB.Multi.Completeness
