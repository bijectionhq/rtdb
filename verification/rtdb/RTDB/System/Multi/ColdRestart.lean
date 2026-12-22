import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.ColdRestart

open _root_.Logkeeper.Ideal (Sys)
open _root_.Logkeeper.Composition (RootRef)
open RTDB.Core.Resolve
open RecoveredImage

noncomputable section

/-- RootObject::stored after the outer parse. ColdImage::of has already
checked the cut and reference on this basis. Canonical equality makes
repeating those checks on a second parse redundant, even for partial codecs.
The continuation includes the position, object digest and owner checks. -/
theorem reuse_root {Bytes Root Cut Result : Type} [DecidableEq Bytes]
    (decode : Bytes → Option Root) (encode : Root → Option Bytes)
    (check : Root → Option Cut) (finish : Root → Cut → Option Result) (raw : Bytes) :
    (do
      let root ← decode raw
      let cut ← check root
      let canonical ← encode root
      if canonical = raw then do
        let again ← decode canonical
        let _ ← check again
        finish again cut
      else none) =
    (do
      let root ← decode raw
      let cut ← check root
      let canonical ← encode root
      if canonical = raw then finish root cut else none) := by
  cases opened : decode raw with
  | none => rfl
  | some root =>
    cases checked : check root with
    | none => simp [checked]
    | some cut =>
      cases encoded : encode root with
      | none => simp [checked, encoded]
      | some bytes =>
        by_cases same : bytes = raw
        · subst bytes
          simp [checked, encoded, opened]
        · simp [checked, encoded, same]

variable {W B D X V A : Type} {H : _root_.Logkeeper.Ideal.ChainHash D B} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {src : Source B V A} {store : Store A D} {ref : RootRef Nat D}
  {i n : Nat} {image : Image A} {linked : Nat → List (Core.Framed V) → Bool}

/-- The checked reference selects the start. Only a complete decode
advances the physical position, including slots without a receipt. -/
def restart (source : Source B V A) (read : Opened store ref)
    (links : Nat → List (Core.Framed V) → Bool) (target : Nat) (bytes : List B) :
    Option (Nat × Material × Directory A) :=
  if ref.db = source.db then
    (resumePage source.basis source.openFrame source.codec (advance source)
      links ref.through target read.view bytes).map fun view => (target, view)
  else none

private theorem coordinates (pub : Published line src store i n image ref) :
    ref.db = src.db ∧ ref.through = n :=
  ⟨congrArg RootRef.db pub.emitted, (congrArg RootRef.through pub.emitted).trans pub.through⟩

theorem atCut (pub : Published line src store i n image ref)
    (binding : Binding store) (read : Opened store ref) (empty : linked n [] = true) :
    restart src read linked n [] = some (n, image.material, directory image.receipts) := by
  obtain ⟨db, cut⟩ := coordinates pub
  rw [restart, ite_eq_left db, cut, pub.opened binding read]
  rw [resumePage_replay src linked n n _ [] (frames := []) (items := []) rfl rfl empty rfl] <;> rfl

theorem «partial» (pub : Published line src store i n image ref) (binding : Binding store)
    (missing : store.pages (store.digest (writePages image)) = none) :
    ¬ Nonempty (Opened store ref) := by
  rintro ⟨read⟩
  rw [(pub.toProtected.selected binding read).2.2] at missing
  contradiction

theorem foreign (pub : Published line src store i n image ref) (binding : Binding store)
    (other : Pages A) (different : other ≠ writePages image)
    (found : store.pages (store.digest (writePages image)) = some other) :
    ¬ Nonempty (Opened store ref) := by
  rintro ⟨read⟩
  exact different (Option.some.inj (found.symm.trans (pub.toProtected.selected binding read).2.2))

theorem wrongStream (read : Opened store ref) (target : Nat) (bytes : List B)
    (wrong : ref.db ≠ src.db) : restart src read linked target bytes = none := by
  simp [restart, wrong]

theorem short (read : Opened store ref) {target : Nat} {bytes : List B}
    (gap : ref.through + bytes.length < target) : restart src read linked target bytes = none := by
  simp [restart, interrupted_suffix src linked _ _ read.view bytes (Nat.ne_of_lt gap)]

/-- Concatenated verified responses may split a batch of records across
pages. The reader folds the decoded items once. The historical prefix
appears only in the proof of agreement with uninterrupted execution. -/
theorem resume {xs : List (Chunk V A)} {m : Material}
    (pub : Published line src store i n ⟨m, Retained.project (events xs)⟩ ref)
    (binding : Binding store) (read : Opened store ref)
    (prior : Run line src i n xs) (folded : materialize src xs = some m)
    {first last limit : Nat} {bytes : List B} {frames : List (Core.Framed V)} {items : Chunk V A}
    (pages : ReadPages H d0 states first last n bytes limit) (later : i ≤ first)
    (opened : pageFrames src.basis src.openFrame n bytes = some frames)
    (links : linked n frames = true) (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (legal : Multi.Record.Valid src.producer (Retained.project (events xs)) items) :
    ∃ ys, Suffix line src i n xs last (n + bytes.length) ys ∧ ys.flatten = items ∧
      (xs ++ ys).flatten.length = n + bytes.length ∧ n + bytes.length ≤ limit ∧
      restart src read linked (n + bytes.length) bytes =
        (materialize src (xs ++ ys)).map fun result =>
          (n + bytes.length, result, directory (Retained.project (events (xs ++ ys)))) := by
  have empty : Suffix line src i n xs i n [] := .start
  obtain ⟨ys, tail, same⟩ := pages.extend_suffix empty later opened decoded (by simpa using legal)
  rw [List.nil_append] at tail
  obtain ⟨run, installed, _⟩ := tail.installed pub.toProtected binding read prior folded
  refine ⟨ys, tail, same, run.slot_count, pages.available, ?_⟩
  have chunks : replay src read.view [items] = replay src read.view ys := by
    have flat : advance src (some read.view.1) ys.flatten =
        ys.foldl (advance src) (some read.view.1) := by
      unfold advance applyChunk
      rw [List.foldl_flatten]
    unfold replay
    rw [← flat]
    simp [events, same]
  obtain ⟨db, cut⟩ := coordinates pub
  rw [restart, ite_eq_left db, cut, resumePage_replay src linked _ _ _ _ rfl opened links decoded,
    chunks, installed]
  cases materialize src (xs ++ ys) <;> rfl

open Multi.Record.ExampleA in
/-- Same selected image, requested end and replacement reader.
Dropping the last member withholds even the already available receipts. -/
theorem splitDelivery :
    let source := sourceA (Multi.Record.ExampleA.codec Command) Multi.Record.ExampleA.producer
    ∃ w : Surviving Multi.Record.ExampleA.row source (front Command) (back Command),
      restart source w.read linkedA 6 (HistoryA.suffix Multi.Record.ExampleA.row).records =
        some (6, emptyMaterial, directory (Retained.project (events [front Command, back Command]))) ∧
      restart source w.read linkedA 6 [Multi.Record.ExampleA.row 4, Multi.Record.ExampleA.row 5] =
        none := by
  intro source
  obtain ⟨w⟩ := recovered_example.surviving
  obtain ⟨db, cut⟩ := coordinates w.publication
  refine ⟨w, ?_, short w.read (by rw [cut]; decide)⟩
  have rows := (w.suffix.installed w.publication.toProtected w.binding w.read w.prior w.folded).2.2
  change w.rows = directory (Retained.project (events [front Command, back Command])) at rows
  rw [restart, ite_eq_left db, cut, w.live, rows] <;> rfl

end
end RTDB.System.Multi.ColdRestart
