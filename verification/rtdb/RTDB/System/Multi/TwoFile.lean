import RTDB.System.Multi.MultiCatalog
import RTDB.System.Multi.NativeIncorporation

set_option autoImplicit false

namespace RTDB.System.Multi.TwoFile

open CheckpointMaterial
open RecoveredImage

variable {A E S : Type}

/-- Ordinary, unmasked projection. A compact row is a slot observation,
not a transaction that can be judged again. The later file may neither
advance the floor nor shadow an earlier slot on this branch. -/
def valid (version : E → Nat) (a b : Payload A E) : Bool :=
  b.floor.isNone &&
  decide ((a.receipts ++ b.receipts).map Prod.fst).Nodup &&
  a.receipts.all (fun r => decide (42 ≤ r.2.pos ∧ r.2.pos ≤ 46)) &&
  b.receipts.all (fun r => decide (r.2.pos = 48)) &&
  a.effects.all (fun e => decide (42 ≤ version e ∧ version e ≤ 46)) &&
  b.effects.all (fun e => decide (version e = 48)) &&
  decide (a.effects.Pairwise fun x y => version x ≤ version y)

/-- Comparison target for downstream compact retry and application readers. -/
def combine (a b : Payload A E) : Payload A E :=
  ⟨a.floor, a.receipts ++ b.receipts, a.effects ++ b.effects⟩

/-- Fold the physical lists from the selected tree. Repeated versions keep
their encoded order. The accumulator need not be commutative or idempotent. -/
def applyFiles (version : E → Nat) (step : S → Payload A E → S) (start : S)
    (media : Option (Tree × List (Payload A E))) : Option S := do
  let (t, [a,b]) ← media | none
  let [p,q] := required t | none
  if t.metadata.2 = 11 ∧ t.tables = (MultiCatalog.tree t.metadata.1 p.digest q.digest).tables ∧
      valid version a b = true then
    return step (step start a) b
  else none

private def collectFile (out part : Payload A E) : Payload A E :=
  ⟨out.floor.orElse (fun _ => part.floor),
    part.receipts.foldl (fun rows row => rows ++ [row]) out.receipts,
    part.effects.foldl (fun effects effect => effects ++ [effect]) out.effects⟩

def openFiles (version : E → Nat) (media : Option (Tree × List (Payload A E))) :=
  applyFiles version collectFile ⟨none, [], []⟩ media

variable (version : E → Nat) (db old tail : Nat) (a b : Payload A E)

theorem applied (step : S → Payload A E → S) (start : S)
    (ok : valid version a b = true) :
    applyFiles version step start (some (MultiCatalog.tree db old tail, [a,b])) =
      some (step (step start a) b) := by
  change (if 11 = 11 ∧ (MultiCatalog.tree db old tail).tables =
    (MultiCatalog.tree db old tail).tables ∧ valid version a b = true then
      some (step (step start a) b) else none) = _
  exact ite_eq_left ⟨rfl, rfl, ok⟩

private theorem collect_eq {X : Type} (xs ys : List X) :
    ys.foldl (fun acc x => acc ++ [x]) xs = xs ++ ys := by
  induction ys generalizing xs with
  | nil => simp
  | cons y ys ih => simp [ih, List.append_assoc]

theorem opened (ok : valid version a b = true) :
    openFiles version (some (MultiCatalog.tree db old tail, [a,b])) = some (combine a b) := by
  have floor : b.floor = none := by
    cases h : b.floor with
    | none => rfl
    | some t => simp [valid, h] at ok
  unfold openFiles
  rw [applied version db old tail a b _ _ ok]
  simp only [collectFile, combine, collect_eq, List.nil_append]
  cases a.floor <;> simp [Option.orElse, floor]

/-- Every occurrence reaches the corresponding observer, even if a batch
has no application effect. Receipt and application observers are separate. -/
theorem observed {T : Type} (row : S → Core.Resolve.Retained.Slot × Compact.Row A → S)
    (effect : T → E → T) (s : S) (t : T) (ok : valid version a b = true) :
    applyFiles version (fun (acc : S × T) (p : Payload A E) =>
      (p.receipts.foldl row acc.1, p.effects.foldl effect acc.2)) (s,t)
      (some (MultiCatalog.tree db old tail, [a,b])) =
      some ((combine a b).receipts.foldl row s, (combine a b).effects.foldl effect t) := by
  rw [applied version db old tail a b _ _ ok]
  simp only [combine, List.foldl_append]

theorem invalid (bad : valid version a b = false) :
    openFiles version (some (MultiCatalog.tree db old tail, [a,b])) = none := by
  change (if 11 = 11 ∧ (MultiCatalog.tree db old tail).tables =
    (MultiCatalog.tree db old tail).tables ∧ valid version a b = true then
      some (collectFile (collectFile ⟨none, [], []⟩ a) b) else none) = _
  simp [bad]

theorem outside (e : E) (wrong : version e ≠ 48) :
    openFiles version (some (MultiCatalog.tree db old tail, [a, ⟨none, [], [e]⟩])) = none := by
  apply invalid
  simp [valid, wrong]

theorem missing (t : Tree) :
    openFiles (A := A) version none = none ∧
    openFiles version (some (t, [b])) = none := ⟨rfl, rfl⟩

theorem empty_old :
    let empty : Payload A E := ⟨none, [], []⟩
    openFiles version (some (MultiCatalog.tree db old tail, [empty,empty])) = some empty :=
  by
    intro empty
    exact opened version db old tail empty empty (by rfl)

theorem tie :
    let p : Payload A Nat := ⟨none, [], [1,2]⟩
    let q : Payload A Nat := ⟨none, [], [2,1]⟩
    let last : Payload A Nat := ⟨none, [], []⟩
    let first := fun (_ : Nat) => 42
    let observe := fun (media : Option (Tree × List (Payload A Nat))) =>
      (openFiles first media).bind fun result => result.effects.head?
    observe (some (MultiCatalog.tree db old tail, [p,last])) = some 1 ∧
    observe (some (MultiCatalog.tree db old tail, [q,last])) = some 2 := by
  intro p q last first observe
  dsimp only [observe]
  rw [opened first db old tail p last (by rfl), opened first db old tail q last (by rfl)]
  exact ⟨rfl, rfl⟩

end RTDB.System.Multi.TwoFile
