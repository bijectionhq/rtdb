import RTDB.System.Multi.CheckpointAdmission

/-!
Maintain the admission projection without storing any receipt body or
any individual receipt stamp. Reclamation uses one monotone floor.
The characterization below is for serialization, including the full
language of future mixed schedules. It makes no claim about retry.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.CheckpointMaterial.Admission
open RTDB.Core.Resolve
open RTDB.Core.Resolve.Retained

variable {A E : Type}

/-- The slots in the finite support are exactly those for which occupancy
is still relevant. This relation deliberately ignores enumeration order. -/
structure Tracks (a : Admission) (s : State A) : Prop where
  low : a.floor = s.floor
  head : a.lastTx = s.lastTx
  keys : ∀ k, k ∈ a.occupied ↔
    reached s.floor k.horizon = false ∧ (s.rows k).isSome = true

theorem tracks_pack (fp : Request → Core.Digest) (effects : List E)
    {es : List (Event A)} {orders : Orders A} (legal : Serialized orders (project []) es) :
    (pack fp es effects).admission.Tracks (project es) :=
  ⟨rfl, head_pack fp effects legal, occupied_pack fp effects⟩

def empty : Admission := ⟨none, none, []⟩

def advance (a : Admission) : Event A → Admission
  | .tx x =>
    let k := x.request.slot
    if reached a.floor k.horizon = false ∧ k ∉ a.occupied then
      ⟨a.floor, some (x.pos, x.time), k :: a.occupied⟩
    else a
  | .floor t =>
    let lo := some (max t (a.floor.getD t))
    ⟨lo, a.lastTx, a.occupied.filter fun k => !reached lo k.horizon⟩
  | .erase _ | .restore .. => a

variable {a b : Admission} {s : State A}

theorem Tracks.free (h : a.Tracks s) (k : Slot) :
    (reached a.floor k.horizon = false ∧ k ∉ a.occupied) ↔ admissible s k := by
  rw [h.low, h.keys]
  unfold admissible
  cases reached s.floor k.horizon <;> cases s.rows k <;> simp

theorem Tracks.allows (h : a.Tracks s) (k : Slot) :
    admissible (a.state A) k ↔ admissible s k := by
  rw [← h.free]
  simp [admissible, state]

theorem Tracks.step (h : a.Tracks s) (e : Event A) :
    (a.advance e).Tracks (Retained.step s e) := by
  cases e with
  | tx x =>
    simp only [advance, Retained.step, h.free]
    by_cases ok : admissible s x.request.slot
    · rw [ite_eq_left ok, ite_eq_left ok]
      refine ⟨h.low, rfl, fun k => ?_⟩
      simp only [List.mem_cons, h.keys]
      by_cases same : k = x.request.slot
      · subst k; simp [ok.1]
      · simp [same]
    · rw [ite_eq_right ok, ite_eq_right ok]
      exact h
  | floor t =>
    simp only [advance, Retained.step, h.low]
    refine ⟨rfl, h.head, fun k => ?_⟩
    rw [List.mem_filter, h.keys]
    constructor
    · exact fun ⟨⟨_, hit⟩, live⟩ => ⟨by simpa using live, hit⟩
    · rintro ⟨live, hit⟩
      refine ⟨⟨Bool.eq_false_iff.mpr (fun bad => ?_), hit⟩, by simp [live]⟩
      exact Bool.false_ne_true (live.symm.trans (reached_step s _ (.floor t) bad))
  | erase u | restore _ _ =>
    refine ⟨h.low, h.head, fun k => ?_⟩
    simp [advance, Retained.step, redact, h.keys]

theorem Tracks.continue (h : a.Tracks s) (es : List (Event A)) :
    (es.foldl advance a).Tracks (es.foldl Retained.step s) := by
  induction es generalizing a s with
  | nil => exact h
  | cons x xs ih => exact ih (h.step x)

theorem initial : empty.Tracks (project ([] : List (Event A))) := by
  refine ⟨rfl, rfl, fun k => ?_⟩
  simp [empty, project]

theorem tracks (es : List (Event A)) :
    (es.foldl advance empty).Tracks (project es) :=
  initial.continue es

theorem Tracks.schedules (h : a.Tracks s) (orders : Orders A) (es : List (Event A)) :
    Serialized orders (a.state A) es ↔ Serialized orders s es :=
  ⟨serialized_transfer h.low h.head (fun k _ => (h.allows k).mp),
   serialized_transfer h.low.symm h.head.symm (fun k _ => (h.allows k).mpr)⟩

theorem nodup (a : Admission) (es : List (Event A)) (unique : a.occupied.Nodup) :
    (es.foldl advance a).occupied.Nodup := by
  induction es generalizing a with
  | nil => exact unique
  | cons e es ih =>
    apply ih
    cases e with
    | tx x =>
      simp only [advance]
      split
      · rename_i ok
        exact List.nodup_cons.mpr ⟨ok.2, unique⟩
      · exact unique
    | floor t => exact List.Pairwise.filter _ unique
    | erase _ | restore _ _ => exact unique

/-- This comparison ignores order of the finite key list, which can
vary when the checkpoint was packed in a different order. -/
def Same (a b : Admission) : Prop :=
  a.floor = b.floor ∧ a.lastTx = b.lastTx ∧ ∀ k, k ∈ a.occupied ↔ k ∈ b.occupied

variable {xs ys : List (Event A)}

theorem exact_state (x : a.Tracks (project xs)) (y : b.Tracks (project ys)) :
    a.Same b ↔ ((project xs).lastTx = (project ys).lastTx ∧
      ∀ k, admissible (project xs) k ↔ admissible (project ys) k) := by
  constructor
  · rintro ⟨floor, stamp, keys⟩
    refine ⟨x.head.symm.trans (stamp.trans y.head), fun k => ?_⟩
    rw [← x.free, ← y.free, floor, keys]
  · rintro ⟨stamp, admit⟩
    have low := admissible_floor admit
    refine ⟨x.low.trans (low.trans y.low.symm), x.head.trans (stamp.trans y.head.symm),
      fun k => ?_⟩
    have eq := admit k
    rw [x.keys, y.keys, low]
    unfold admissible at eq
    rw [low] at eq
    cases t : reached (project ys).floor k.horizon <;>
      cases l : (project xs).rows k <;> cases r : (project ys).rows k <;>
      simp [t, l, r] at eq ⊢

theorem futures_iff (x : a.Tracks (project xs)) (y : b.Tracks (project ys)) :
    (∀ orders es, Serialized orders (a.state A) es ↔ Serialized orders (b.state A) es) ↔
      a.Same b := by
  simp only [x.schedules, y.schedules]
  exact (admission_equivalence xs ys).trans (exact_state x y).symm

theorem probes_iff (x : a.Tracks (project xs)) (y : b.Tracks (project ys)) :
    (∀ k p t,
      Serialized (fun _ => some (admissionTurn A k p t)) (a.state A) [.tx (admissionProbe A k p t)] ↔
      Serialized (fun _ => some (admissionTurn A k p t)) (b.state A) [.tx (admissionProbe A k p t)]) ↔
      a.Same b := by
  simp only [x.schedules, y.schedules]
  exact (admission_probes_iff xs ys).trans (exact_state x y).symm

theorem checkpoint_online (fp : Request → Core.Digest) (effects : List E)
    {es : List (Event A)} {orders : Orders A} (legal : Serialized orders (project []) es)
    (tail : List (Event A)) :
    ((pack fp es effects).admission).Same (es.foldl advance empty) ∧
    (tail.foldl advance (pack fp es effects).admission).Same
      ((es ++ tail).foldl advance empty) := by
  have indexed := tracks_pack fp effects legal
  have next : (tail.foldl advance (pack fp es effects).admission).Tracks (project (es ++ tail)) := by
    rw [project, List.foldl_append]
    exact indexed.continue tail
  exact ⟨(exact_state indexed (tracks es)).mpr ⟨rfl, fun _ => Iff.rfl⟩,
    (exact_state next (tracks (es ++ tail))).mpr ⟨rfl, fun _ => Iff.rfl⟩⟩

end RTDB.System.Multi.CheckpointMaterial.Admission
