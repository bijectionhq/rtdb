import RTDB.Core.ChangePosting
import RTDB.Repr.Flush
import RTDB.System.Multi.CheckpointMaterial
import RTDB.System.Multi.Incorporation
import RTDB.System.Multi.PublishedSuccessor
import RTDB.System.Multi.ResidualReplay

set_option autoImplicit false

namespace RTDB.System.Compose.TableCuts

open Multi Multi.RecoveredImage Core.Resolve
open _root_.Logkeeper.Ideal (Sys ChainInjective)
open _root_.Logkeeper.Composition (RootRef)

variable {B V A W D X : Type}

/-- Required tables at one frozen transaction, including internal tables.
Each reader may use a different guard horizon on each table. -/
def Preserves (cut : Nat) (required : List Material) : Prop :=
  ∀ m ∈ required, ∀ live since : Nat,
    (since < live ∨ since < m.catalog.hot.flushed) ↔
      (since < (if live ≤ cut then 0 else live) ∨ since < m.catalog.hot.flushed)

theorem coverage_iff (cut : Nat) (required : List Material) :
    Preserves cut required ↔ ∀ m ∈ required, cut ≤ m.catalog.hot.flushed := by
  constructor
  · intro safe m member
    have test := safe m member cut m.catalog.hot.flushed
    rw [ite_eq_left (Nat.le_refl cut)] at test
    omega
  · intro covered m member live since
    exact Core.ChangePosting.absorption_preserves_candidate live m.catalog.hot.flushed cut
      (covered m member)

/-- Both readers see the same receipt history. Only one can discard both live marks.
The second table in the short installation still has the predecessor tail. -/
theorem lagging_table (db old current : Nat) (xs : List (Chunk V A)) :
    let f : Repr.Catalog.File := ⟨2, current, 2, 42, 48, true⟩
    let ready := CheckpointMaterial.image old f xs
    let short : Image A := ⟨⟨⟨CheckpointMaterial.before old, []⟩, [], []⟩, ready.receipts⟩
    let second : Material :=
      ⟨⟨Repr.Catalog.applyPublication (CheckpointMaterial.before old) 54
        (CheckpointMaterial.output f), []⟩, [], []⟩
    change db 1 short.material ⟨53, .catalog (.publication (CheckpointMaterial.output f))⟩ =
        some ready.material ∧
      change db 2 short.material ⟨54, .catalog (.publication (CheckpointMaterial.output f))⟩ =
        some second ∧
      directory ready.receipts = directory short.receipts ∧
      Preserves 48 [ready.material, second] ∧
      ¬ Preserves 48 [ready.material, short.material] := by
  intro f ready short second
  refine ⟨rfl, rfl, rfl, (coverage_iff _ _).mpr ?_, fun safe => ?_⟩
  · intro m member
    simp only [List.mem_cons, List.not_mem_nil, or_false] at member
    rcases member with rfl | rfl <;> exact Nat.le_refl 48
  · have impossible : 48 ≤ 46 := (coverage_iff _ _).mp safe short.material (by simp)
    omega

/-- One entry per physical ordinal, even for an empty decision or a silent control.
Only the material instruction is local. Erasure keeps its receipt event. -/
def visible (item : Multi.Record.Item V A Command) :=
  (item.version, item.events, NonemptySuffix.arms [item])

private theorem aligned {frames : List (Core.Framed V)} {xs ys : Chunk V A}
    {a b : Source B V A}
    (faithful : ∀ f x y, a.codec.read a.basis f = some x →
      b.codec.read b.basis f = some y → visible x = visible y)
    (left : frames.mapM (a.codec.read a.basis) = some xs)
    (right : frames.mapM (b.codec.read b.basis) = some ys) :
    xs.map visible = ys.map visible := by
  induction frames generalizing xs ys with
  | nil =>
    simp at left right
    subst xs
    subst ys
    rfl
  | cons f fs ih =>
    cases l : a.codec.read a.basis f with
    | none => simp [List.mapM_cons, l] at left
    | some x =>
      cases r : b.codec.read b.basis f with
      | none => simp [List.mapM_cons, r] at right
      | some y =>
        cases ls : fs.mapM (a.codec.read a.basis) with
        | none => simp [List.mapM_cons, l, ls] at left
        | some us =>
          cases rs : fs.mapM (b.codec.read b.basis) with
          | none => simp [List.mapM_cons, r, rs] at right
          | some vs =>
            simp [List.mapM_cons, l, ls] at left
            simp [List.mapM_cons, r, rs] at right
            subst xs
            subst ys
            rw [List.map_cons, List.map_cons, faithful f x y l r, ih ls rs]

variable {H : D → B → D} {d0 : D} {key : W → Nat}
  {states : Nat → Sys Nat W B X} {line : Log.Logkeeper.Timeline H d0 key states}
  {a b : Source B V A} {i j target t : Nat} {xs ys : List (Chunk V A)}

/-- Historical comparison at a common retained target. The two opened runs can
have unrelated page partitions. No equality of catalog instructions is needed. -/
theorem same_order (left : RecoveredImage.Run line a i target xs)
    (right : RecoveredImage.Run line b j target ys)
    (inj : ChainInjective H) (early : i ≤ t) (late : j ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through)
    (basis : a.basis = b.basis) (opener : a.openFrame = b.openFrame)
    (faithful : ∀ f x y, a.codec.read a.basis f = some x →
      b.codec.read b.basis f = some y → visible x = visible y) :
    xs.flatten.map visible = ys.flatten.map visible := by
  obtain ⟨f, read, parsed⟩ := left.retained_physical inj early keep
  obtain ⟨g, read', parsed'⟩ := right.retained_physical inj late keep
  rw [basis, opener] at read
  have eq := Option.some.inj (read.symm.trans read')
  subst g
  exact aligned (a := a) (b := b) faithful parsed parsed'

private theorem same_events {us vs : Chunk V A} (order : us.map visible = vs.map visible) :
    us.map Multi.Record.Item.events = vs.map Multi.Record.Item.events := by
  have eq := congrArg (List.map (fun entry : Nat × List (Retained.Event A) ×
      List (Retained.Tx A × List (Core.Op V)) => entry.2.1)) order
  simpa only [List.map_map, Function.comp_def, visible] using eq

/-- Use the original producer once. The second projection gives the same
predecessor for that turn, even when the immediately preceding item was
another table's publication or an erase. -/
theorem joint_guard {front back : Chunk V A} {tx : Retained.Tx A} {ops : List (Core.Op V)}
    (run : RecoveredImage.Run line a i target xs)
    (agree : ∀ n : Nat, (xs.flatten.take n).map visible = (ys.flatten.take n).map visible)
    (split : xs.flatten = front ++ .tx tx ops :: back) :
    let prior := ((ys.flatten.take front.length).map Multi.Record.Item.events).flatten.foldl
      Retained.step (Retained.project [])
    ∃ input, a.producer.input tx.pos = some input ∧ input.globalThrough + 1 = tx.pos ∧
      Retained.judge prior input.turn = .append tx ∧ input.selected = ops := by
  have valid := run.valid
  rw [split] at valid
  have prefixOrder := agree front.length
  rw [split, List.take_left' rfl] at prefixOrder
  obtain ⟨input, issued, _, position, judged, _, _, chosen, _⟩ := Multi.Record.original valid
  refine ⟨input, issued, position, ?_, chosen⟩
  rw [← same_events prefixOrder]
  exact judged

/-- The cut and admitted prefix belong to one table. A different page grouping
may be used for the residual, including a rejected change anywhere in it. -/
theorem regroup {after : Nat} {before installed : Material} {items : Chunk V A}
    {changed : List Nat} {prior tail : List (Chunk V A)}
    (ordered : Incorporation.Ordered a after before items changed installed)
    (base : materialize a prior = some before)
    (partition : (prior ++ (items :: tail)).flatten = xs.flatten) :
    replay a (installed, directory (Retained.project (events prior))) tail = full a xs := by
  rw [ordered.restart base tail]
  unfold full
  rw [← NonemptySuffix.replay_flat _ _ (prior ++ (items :: tail)), partition,
    NonemptySuffix.replay_flat]

/-- At each ordinal a guard can inspect a whole transaction and its preceding
controls. A join keeps both owner results (including pins and outstanding work)
and uses a single directory. Failure of either owner precludes this conclusion. -/
theorem replay_join {ma mb : Material} {da db : Directory A}
    (order : xs.flatten.map visible = ys.flatten.map visible)
    (left : full a xs = some (ma, da)) (right : full b ys = some (mb, db)) :
    da = db ∧ materialize a xs = some ma ∧ materialize b ys = some mb ∧
    ∀ n : Nat, (xs.flatten.take n).map visible = (ys.flatten.take n).map visible := by
  have ev : events xs = events ys := congrArg List.flatten (same_events order)
  have prefixEq (n : Nat) := congrArg (List.take n) order
  change (materialize a xs).map (fun m =>
    (m, (events xs).foldl Directory.step (directory (Retained.project [])))) = _ at left
  change (materialize b ys).map (fun m =>
    (m, (events ys).foldl Directory.step (directory (Retained.project [])))) = _ at right
  rw [ev] at left
  cases la : materialize a xs with
  | none => rw [la] at left; contradiction
  | some l =>
    cases rb : materialize b ys with
    | none => rw [rb] at right; contradiction
    | some r =>
      rw [la] at left
      rw [rb] at right
      cases left
      cases right
      exact ⟨rfl, rfl, rfl, fun n => by simpa only [List.map_take] using prefixEq n⟩

/-- The projections can finish at different times and incorporate different
numbers of slots. Both resume the one guarded stream through the same target. -/
theorem compose {pa pb ta tb : List (Chunk V A)} {ca cb : Chunk V A}
    {oldA oldB newA newB ma mb : Material} {da db : Directory A}
    {changedA changedB : List Nat}
    (left : RecoveredImage.Run line a i target xs)
    (right : RecoveredImage.Run line b j target ys)
    (inj : ChainInjective H) (early : i ≤ t) (late : j ≤ t)
    (keep : ∀ S L, (states t).lost S = some L → target ≤ L.through)
    (basis : a.basis = b.basis) (opener : a.openFrame = b.openFrame)
    (faithful : ∀ f x y, a.codec.read a.basis f = some x →
      b.codec.read b.basis f = some y → visible x = visible y)
    (oa : Incorporation.Ordered a pa.flatten.length oldA ca changedA newA)
    (ob : Incorporation.Ordered b pb.flatten.length oldB cb changedB newB)
    (ba : materialize a pa = some oldA) (bb : materialize b pb = some oldB)
    (sa : (pa ++ (ca :: ta)).flatten = xs.flatten)
    (sb : (pb ++ (cb :: tb)).flatten = ys.flatten)
    (ra : replay a (newA, directory (Retained.project (events pa))) ta = some (ma, da))
    (rb : replay b (newB, directory (Retained.project (events pb))) tb = some (mb, db)) :
    da = db ∧ materialize a xs = some ma ∧ materialize b ys = some mb ∧
    ∀ n : Nat, (xs.flatten.take n).map visible = (ys.flatten.take n).map visible := by
  rw [regroup oa ba sa] at ra
  rw [regroup ob bb sb] at rb
  exact replay_join (same_order left right inj early late keep basis opener faithful) ra rb

open Repr.Flush in
/-- Each cut need only account for rows it actually removes. On the second
pass, rows already absorbed are absent. Rows of a batch share one position,
so filtering cannot split a transaction across the installed and live sides. -/
theorem overlap {Row : Type} {s : State Row} {history : List (Positioned Row)}
    {lo hi : Nat} (run : Reached Row s history)
    (forward : s.absorbed ≤ lo) (ordered : lo ≤ hi) (frozen : hi ≤ s.head)
    (first second : Row → Material) (early late : List Material)
    (tracksA : ∀ r ∈ s.live, r.1 ≤ lo → first r.2 ∈ early)
    (tracksB : ∀ r ∈ (s.absorb lo).live, r.1 ≤ hi → second r.2 ∈ late)
    (safeA : Preserves lo early) (safeB : Preserves hi late) :
    Reached Row ((s.absorb lo).absorb hi) history ∧
      ((s.absorb lo).absorb hi).live = tailAfter hi history ∧
      ((s.absorb lo).absorb hi).live = (s.absorb hi).live := by
  have one := run.absorb lo forward (Nat.le_trans ordered frozen)
    (fun row => (first row).catalog.hot.flushed)
    (fun r mem le => (coverage_iff _ _).mp safeA _ (tracksA r mem le))
  have two := one.absorb hi ordered frozen (fun row => (second row).catalog.hot.flushed)
    (fun r mem le => (coverage_iff _ _).mp safeB _ (tracksB r mem le))
  refine ⟨two, (live_is_suffix two).1, ?_⟩
  change tailAfter hi (tailAfter lo s.live) = tailAfter hi s.live
  simp only [tailAfter, List.filter_filter]
  apply List.filter_congr
  intro r _
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  exact ⟨And.left, fun h => ⟨h, Nat.lt_of_le_of_lt ordered h⟩⟩

private theorem published_tail {db table version cut : Nat} {before after : Material}
    {output : Repr.Catalog.Publication}
    (adjacent : output.tail = some ⟨before.catalog.hot.flushed, cut⟩)
    (applied : change db table before ⟨version, .catalog (.publication output)⟩ = some after) :
    after.catalog.hot.flushed = cut := by
  cases h : Repr.Catalog.decide before.catalog.hot version output <;>
    simp [change, Repr.Catalog.step, Repr.Catalog.publish, h] at applied
  subst after
  simp [Repr.Catalog.applyPublication, adjacent]

/-- At the selected single-table installation the admitted tail supplies
the guard bound. Opening and linking the four retained controls is separate
from authenticating the object. No second application of its file is needed. -/
theorem selected {journal : Database.Journal V} {through : Nat}
    {src : Source (Database.Slot V) V A} {store : RecoveredImage.Store A D}
    {m : Material} {ref : RootRef Nat D}
    {hash : D → Database.Slot V → D}
    {sys : Nat → Sys Nat W (Database.Slot V) X}
    {timeline : Log.Logkeeper.Timeline hash d0 key sys}
    (flush : Database.Incorporated journal timeline src store i through xs m ref)
    (binding : Binding store) (read : Opened store ref)
    (page : Log.Page journal.view) (start : page.after = through)
    (stop : page.through = through + 4)
    (opened : pageFrames src.basis src.openFrame through page.records = some flush.frames)
    (links : linkedA through flush.frames = true) :
    Preserves flush.transaction [read.view.1] ∧
      ResidualReplay.resume src linkedA journal.view.floor through page.through
        flush.publication.frontier flush.version flush.output read.view page.records =
      full src (xs ++ [Incorporation.controls flush.publication.frontier flush.version flush.output]) := by
  constructor
  · have view := (RootPublication.published flush.publication).opened binding read
    rw [view, coverage_iff]
    intro mat member
    have eq : mat = m := List.mem_singleton.mp member
    subst mat
    exact Nat.le_of_eq (published_tail flush.adjacent flush.admitted).symm
  · exact ResidualReplay.installed flush binding read page start stop opened links

open Repr.Flush in
/-- The two catalog versions controlling live absorption are 46 and 48.
The physical root through 11 and its mapped frontier 51 are different bounds. -/
theorem successor {R Row : Type} (x : PublishedSuccessor.Input R) (xs : List (Chunk V A))
    {state : State Row} {history : List (Positioned Row)}
    (run : Reached Row state history) (start : state.absorbed ≤ 46) (tip : 48 ≤ state.head) :
    let image := CheckpointMaterial.image x.oldDigest x.file xs
    CheckpointMaterial.tables (CheckpointMaterial.tree x.db 11 1 x.file) = [1] ∧
      Preserves 48 [image.material] ∧
      Reached Row ((state.absorb 46).absorb 48) history ∧
      ((state.absorb 46).absorb 48).live = tailAfter 48 history ∧
      ((state.absorb 46).absorb 48).live = (state.absorb 48).live := by
  intro image
  let first : Material := ⟨⟨CheckpointMaterial.before x.oldDigest, []⟩, [], []⟩
  have safeA : Preserves 46 [first] := by
    apply (coverage_iff _ _).mpr
    intro m mem
    rw [List.mem_singleton.mp mem]
    exact Nat.le_refl 46
  have safeB : Preserves 48 [image.material] := by
    apply (coverage_iff _ _).mpr
    intro m mem
    rw [List.mem_singleton.mp mem]
    exact Nat.le_refl 48
  exact ⟨rfl, safeB, overlap run start (by decide : 46 ≤ 48) tip
    (fun _ => first) (fun _ => image.material) [first] [image.material]
    (fun _ _ _ => List.mem_cons_self) (fun _ _ _ => List.mem_cons_self) safeA safeB⟩

#print axioms coverage_iff
#print axioms lagging_table
#print axioms joint_guard
#print axioms compose
#print axioms overlap
#print axioms selected
#print axioms successor

end RTDB.System.Compose.TableCuts
