import RTDB.Recovery.Cover
import RTDB.Recovery.Tail

set_option linter.unusedSimpArgs false

/-!
# Checkpoint readback correspondence

`Committed::open` decodes the retained frames, projects each singleton
`RootPublish` beacon to an announcement and runs `checkpoint::prepare`,
which selects an image before clipping the vector to the target.
`catalog::roots::open` then reads the selected object and accepts it only through
`readback::names_publication`, `readback::same_image` and `readback::covered_head`.
The warm reader continues from the installed cut with `replay_order::resume` and,
when a record is held, compares the first reread frame through `anchor::readback`.

This module states those native checks over the values the caller actually
compares, composes them with `Cover.Opening` and `Tail.resume`, and separates
the stale catalog, wrong file, gap and time-mismatch histories.
The `checkpoint_readback` link area relates each scalar check to its Rust contract.
The theorems quantify over the projected announcements, not over a particular
decoder callback, so no identity of the callback with a reference decoder is assumed.
-/

namespace RTDB.Recovery.CheckpointReadback

open RTDB.Recovery.Cover

/-- `catalog::readback::TOP_PAGE_SEQ`: the two high tag bits of the top-page subspace. -/
def topPage : Nat := 0xc000000000000000

/-- The object name and digest of a fetched root name the published cut and root. -/
def namesPublication [DecidableEq D] (seq through : Nat) (stored expected : D) : Bool :=
  decide (seq = topPage + through ∧ stored = expected)

/-- The top digest reconstructed from the visited pages and the fold digest bound to it. -/
def sameImage [DecidableEq D] (observedTop observedFold top fold : D) : Bool :=
  decide (observedTop = top ∧ observedFold = fold)

/-- The installed fold metadata lies at or below the published frontier at its recorded time. -/
def coveredHead (applied frontier : Nat) (recorded published : Int) : Bool :=
  decide (applied ≤ frontier ∧ recorded = published)

/-- `readback::admits_masking`, decided by `durable_roots::ColdImage` for every owned root on
the writer's encoding and on recovery's decoding: the checkpoint names a masking position at
least the root's own and at most its cut, and raises it only on non-committed (sealed)
evidence. -/
def admitsMasking (own named through : Nat) (committed : Bool) : Bool :=
  decide (own ≤ named ∧ named ≤ through ∧ (named = own ∨ committed = false))

/-- `anchor::digest_match`: a held digest settles the warm comparison of the reread bytes. -/
def digestMatch [DecidableEq H] (held : Option H) (observed : H) : Option Bool :=
  held.map fun previous => decide (previous = observed)

/-- Why `checkpoint::opening` refuses a prepared scan: a gap answer has no basis
to admit an image, and a gap extent lacks frames the target still owes. -/
inductive Refusal where
  | noBasis
  | unavailable
  deriving DecidableEq

/-- `checkpoint::opening`, the decision `Committed::open` takes on a prepared
scan and its extent: a gap answer refuses before a gap extent. Otherwise it
installs the selected image with its anchor and future flag, the admission
basis a later image carries (an exact image admits itself), and whether replay
stops at an unsupported frame still owed. -/
def opening {D K : Type} (s : Opening.Scan D K) (x : Tail.Extent) :
    Except Refusal (Option (Nat × Bool × Edges D K) × Option (Edges D K) × Bool) :=
  match s, x with
  | .gap _, _ => .error .noBasis
  | _, .gap => .error .unavailable
  | s, x =>
    .ok ((match s with
        | .exact anchor future image => some (anchor, future, image)
        | .later anchor future image _ => some (anchor, future, image)
        | _ => none),
      (match s with
        | .later _ _ _ basis => basis
        | _ => none),
      decide (x = .interrupted))

/-- The opening installs an image exactly when the scan answers that image and
the extent is not a gap: the `found` premise of `selected_replay`, with the
extent it then proves complete. The installed basis is the answer's basis
except for an exact image, which the answer admits by itself. -/
theorem opening_image {D K : Type} (s : Opening.Scan D K) (x : Tail.Extent)
    (anchor : Nat) (future : Bool) (image : Edges D K) :
    (∃ basis interrupted, opening s x = .ok (some (anchor, future, image), basis, interrupted)) ↔
      (∃ basis, s.answer = .image anchor future image basis) ∧ x ≠ .gap := by
  cases s <;> cases x <;>
    simp [opening, Opening.Scan.answer, and_comm, and_left_comm, and_assoc, eq_comm]

/-- The `RootPublish` fields the native open compares. -/
structure Published (D : Type) where
  through : Nat
  frontier : Nat
  tThrough : Int
  root : D
  fold : D

/-- One retained publication: the position of its beacon and what it publishes. -/
structure Announced (D : Type) where
  position : Nat
  published : Published D

/-- What `roots::open` observes after reading the named object: its sequence and
stored digest, the top and fold digests reconstructed from the visited pages, and
the restored head's version and system time. -/
structure Installed (D : Type) where
  seq : Nat
  object : D
  top : D
  fold : D
  version : Nat
  time : Int

variable {D : Type}

/-- The three native readback checks of `roots::open`, in source order. -/
def accepts [DecidableEq D] (i : Installed D) (p : Published D) : Bool :=
  namesPublication i.seq p.through i.object p.root &&
    sameImage i.top i.fold p.root p.fold &&
    coveredHead i.version p.frontier i.time p.tThrough

theorem accepts_iff [DecidableEq D] (i : Installed D) (p : Published D) :
    accepts i p = true ↔
      i.seq = topPage + p.through ∧ i.object = p.root ∧ i.top = p.root ∧
        i.fold = p.fold ∧ i.version ≤ p.frontier ∧ i.time = p.tThrough := by
  simp [accepts, namesPublication, sameImage, coveredHead, and_assoc]

/-- The opening input for a read to `target`: the image cut is the published cut. -/
def toBase (target : Nat) (a : Announced D) : AnnouncedBase (Published D) Unit :=
  ⟨a.position, ⟨a.published, a.published.through, target, []⟩⟩

/-- `checkpoint::select` on a total projection: one placement per announcement. -/
def nativeStep (p t : Nat) (s : Opening.Scan (Published D) Unit) (a : Announced D) :
    Opening.Scan (Published D) Unit :=
  (Opening.place p t a.published.through a.position).apply p t s ⟨a.published, a.published.through, t, []⟩

def native (p t : Nat) (xs : List (Announced D)) : Opening.Scan (Published D) Unit :=
  xs.foldl (nativeStep p t) .empty

theorem native_scan (p t : Nat) (xs : List (Announced D)) :
    native p t xs = Opening.scan p t (xs.map (toBase t)) := by
  unfold native Opening.scan
  rw [List.foldl_map]
  congr 1
  funext s a
  exact (Opening.advance_place p t s (toBase t a)).symm

theorem native_answer (p t : Nat) (xs : List (Announced D)) :
    (native p t xs).answer = Opening.answer p t (xs.map (toBase t)) := by
  rw [native_scan, Opening.scan_correct]

/-- An image answer names the last eligible announcement, admitted at the predecessor. -/
theorem image_selected {K : Type} {p t anchor : Nat} {future : Bool}
    {roots : List (AnnouncedBase (Published D) K)} {e : Edges (Published D) K}
    {basis : Option (Edges (Published D) K)}
    (found : Opening.answer p t roots = .image anchor future e basis) :
    ∃ b, selected roots t = some b ∧ b.edges = e ∧ p ≤ e.through ∧ e.through ≤ t ∧ b ∈ roots ∧
      anchor = (if t < b.position then b.edges.through else b.position) ∧
      future = decide (t < b.position) := by
  unfold Opening.answer at found
  split at found
  · cases found
  · rename_i b choice
    split at found
    · rename_i admitted
      cases found
      obtain ⟨member, bound⟩ := List.mem_filter.mp (List.mem_of_getLast? choice)
      exact ⟨b, choice, rfl, by simpa [admitsCheckpoint] using admitted,
        of_decide_eq_true bound, member, rfl, rfl⟩
    · cases found

/-- **Readback correspondence.** If the native scan answers an image and the
native open accepts the object it read, the installed object is the one named
for that exact cut, its visited pages reconstruct the published root and fold,
its metadata is covered at the published time, the cut lies between the physical
predecessor and the target, and the warm reader's first unapplied position is
the successor of that cut (or the read is already current). -/
theorem opened [DecidableEq D] {p t anchor : Nat} {future : Bool} {xs : List (Announced D)}
    {e : Edges (Published D) Unit} {basis : Option (Edges (Published D) Unit)} (i : Installed D)
    (found : (native p t xs).answer = .image anchor future e basis)
    (accepted : accepts i e.imageRoot = true) :
    (∃ a ∈ xs, e.imageRoot = a.published ∧ e.through = a.published.through ∧
        anchor = (if t < a.position then a.published.through else a.position)) ∧
      p ≤ e.imageRoot.through ∧ e.imageRoot.through ≤ t ∧
      i.seq = topPage + e.imageRoot.through ∧ i.object = e.imageRoot.root ∧
      i.top = e.imageRoot.root ∧ i.fold = e.imageRoot.fold ∧
      i.version ≤ e.imageRoot.frontier ∧ i.time = e.imageRoot.tThrough ∧
      Tail.resume e.imageRoot.through t false =
        (if e.imageRoot.through = t then .current else .advance (e.imageRoot.through + 1)) := by
  rw [native_answer] at found
  obtain ⟨b, -, edges, lower, upper, member, anchored, -⟩ := image_selected found
  obtain ⟨a, mem, rfl⟩ := List.mem_map.mp member
  subst edges
  obtain ⟨seq, object, top, fold, version, time⟩ := (accepts_iff i _).mp accepted
  refine ⟨⟨a, mem, rfl, rfl, anchored⟩, lower, upper, seq, object, top, fold, version, time, ?_⟩
  have valid : ¬ t < a.published.through := Nat.not_lt.mpr upper
  unfold Tail.resume
  by_cases same : a.published.through = t
  · simp [toBase, valid, same]
  · simp [toBase, valid, same, Ne.symm same]

/-- The warm anchor with a held digest accepts exactly the same visited bytes,
given no collision between the held and reread frames. Epoch, record and section
agreement cannot substitute once a digest is held. -/
theorem same_visited_bytes [DecidableEq H] (hash : List UInt8 → H) (applied heldEpoch readEpoch : Nat)
    (sameRecord sameSections : Bool) (held reread : List UInt8)
    (noCollision : hash held = hash reread → held = reread) :
    Tail.anchorMatches applied applied (digestMatch (some (hash held)) (hash reread))
        heldEpoch readEpoch sameRecord sameSections = true ↔ reread = held := by
  simp [Tail.anchorMatches, digestMatch]
  exact ⟨fun same => (noCollision same).symm, fun same => same ▸ rfl⟩

/-! ## Separating histories -/

/-- Wrong file: an object whose sequence names another cut is refused even when
every digest and the metadata agree, so byte-identical images at different cuts
never substitute for each other. -/
theorem wrong_file [DecidableEq D] (i : Installed D) (p : Published D) (other : Nat)
    (named : i.seq = topPage + other) (elsewhere : other ≠ p.through) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · exact absurd ((accepts_iff i p).mp h).1 (by omega)

/-- Stale catalog: at the right name, a stored digest or a reconstruction from the
visited pages that differs from the published root is refused. -/
theorem stale_catalog [DecidableEq D] (i : Installed D) (p : Published D)
    (stale : i.object ≠ p.root ∨ i.top ≠ p.root) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · obtain ⟨-, object, top, -⟩ := (accepts_iff i p).mp h
    rcases stale with bad | bad
    · exact absurd object bad
    · exact absurd top bad

/-- One missing premise changes the result: the same object and digests at a
different recorded system time are refused. -/
theorem time_mismatch [DecidableEq D] (i : Installed D) (p : Published D)
    (moved : i.time ≠ p.tThrough) :
    accepts i p = false := by
  cases h : accepts i p
  · rfl
  · exact absurd ((accepts_iff i p).mp h).2.2.2.2.2 moved

/-- Gap: a retained publication below the physical predecessor masks every image. -/
theorem gap_refuses :
    (native 24 27 [(⟨26, ⟨23, 23, 0, (), ()⟩⟩ : Announced Unit)]).answer = .gap := rfl

/-- Positive construction: an exact basis at the predecessor survives an
intervening stale publication, and a later image whose beacon is still in the
future of the read anchors at its own cut. -/
theorem hidden_basis_selected :
    (native 24 27 [(⟨25, ⟨24, 24, 0, (), ()⟩⟩ : Announced Unit), ⟨26, ⟨23, 23, 0, (), ()⟩⟩,
        ⟨28, ⟨25, 25, 0, (), ()⟩⟩]).answer =
      .image 25 true ⟨⟨25, 25, 0, (), ()⟩, 25, 27, []⟩ (some ⟨⟨24, 24, 0, (), ()⟩, 24, 27, []⟩) := rfl

open _root_.Logkeeper.Fold (Fold)
open _root_.Logkeeper.Fold.Fold (Reader Holds replay inOrder)

/-- The decoder supplies the published object. Its position comes from
the delivered frame, including a frame beyond the requested target. -/
def announcements {E : Type} (decode : E → Option (Published D)) (rows : List (Tail.Read E)) :=
  rows.filterMap fun row => (decode row.entry).map (fun p => Announced.mk row.position p)

/-- No fixed amount of lookahead suffices to select the required image
in the absence of a publication delay bound. Even the announced head,
all ordinals, and the anchor agree. The final beacon alone changes the
chosen cut and whether replay precedes its publication. -/
theorem lookahead_necessary (delay : Nat) :
    let head := 26 + delay
    let first : Tail.Read (Option (Published Nat)) := ⟨25, head, 25, some ⟨24, 24, 0, 24, 24⟩⟩
    let middle : List (Tail.Read (Option (Published Nat))) :=
      (List.range' 26 delay).map fun n => ⟨25, head, n, none⟩
    let rows := fun late : Bool =>
      (first :: middle) ++ [⟨25, head, head, if late then some ⟨25, 25, 0, 25, 25⟩ else none⟩]
    let chosen := fun late => (native 24 25 (announcements id (rows late))).answer
    let basis : Edges (Published Nat) Unit := ⟨⟨24, 24, 0, 24, 24⟩, 24, 25, []⟩
    (∀ late, (rows late).map Tail.Read.position = List.range' 25 (delay + 2)) ∧
      chosen false = .image 25 false basis (some basis) ∧
      chosen true = .image 25 true ⟨⟨25, 25, 0, 25, 25⟩, 25, 25, []⟩ (some basis) ∧
      ¬ ∃ choose : List (Tail.Read (Option (Published Nat))) → Opening.Answer (Published Nat) Unit,
        ∀ late, choose ((rows late).take (delay + 1)) = chosen late := by
  intro head first middle rows chosen basis
  have size : (first :: middle).length = delay + 1 := by simp [middle]
  have scanned (late : Bool) : announcements id (rows late) =
      (⟨25, ⟨24, 24, 0, 24, 24⟩⟩ : Announced Nat) ::
      (if late then [⟨head, ⟨25, 25, 0, 25, 25⟩⟩] else []) := by
    cases late <;> simp [announcements, rows, first, middle, List.filterMap_append, List.filterMap_map]
  have ordinary : chosen false = .image 25 false basis (some basis) := by
    unfold chosen
    rw [scanned]
    rfl
  have delayed : chosen true = .image 25 true ⟨⟨25, 25, 0, 25, 25⟩, 25, 25, []⟩ (some basis) := by
    unfold chosen
    rw [scanned]
    have future : 25 < head := by omega
    simp [native, nativeStep, Opening.place, Opening.Placement.apply, Opening.Scan.basis,
      Opening.Scan.answer, future, basis]
  refine ⟨?_, ordinary, delayed, ?_⟩
  · intro late
    have span : List.range' 26 delay ++ [head] = List.range' 26 (delay + 1) :=
      List.range'_append_1 (s := 26) (m := delay) (n := 1)
    rw [List.range'_succ (n := delay + 1)]
    simp [rows, first, middle, span, Function.comp_def]
  · rintro ⟨choose, correct⟩
    have same := (correct false).symm.trans (by
      simpa only [rows, List.take_left' size] using correct true)
    rw [ordinary, delayed] at same
    cases same

/-! ### What a publication's digest reads as

`selected_replay` and `recovered_answers` take as a premise that each publication carries the digest of the fold of
the journal through its cut. `published_of_reads` derives it from how a writer or a replay comes to hold an image. -/

/-- How an engine holds `image` at `cut` of `log`. It is the birth image, or an earlier image with the records up to the
cut folded into it, or an image opened because it has the digest of one so held (`readback::same_image`). `digest` is
`BoundedCatalog::fold_digest`, and `view` is the state that an image stores. -/
inductive Reads {E M I : Type} (F : Fold E M) (digest : Nat → I → D) (view : I → M) (log : List E) : Nat → I → Prop
  | birth {image : I} (empty : view image = F.unit) : Reads F digest view log 0 image
  | applied {cut later : Nat} {before image : I} (held : Reads F digest view log cut before) (le : cut ≤ later)
      (folds : view image = F.op (view before) (F.run ((log.take later).drop cut))) :
      Reads F digest view log later image
  | opened {cut : Nat} {before image : I} (held : Reads F digest view log cut before)
      (same : digest cut image = digest cut before) : Reads F digest view log cut image

/-- An image so held stores the fold of the journal through its cut, however often it was reopened. `reads` says that a
digest determines the state its image stores: the hash binds the pages, and the pages decode to one state. -/
theorem Reads.view_eq {E M I : Type} {F : Fold E M} {digest : Nat → I → D} {view : I → M} {interpret : D → M}
    {log : List E} (reads : ∀ cut image, interpret (digest cut image) = view image) {cut : Nat} {image : I}
    (held : Reads F digest view log cut image) : view image = F.run (log.take cut) := by
  induction held with
  | birth empty => rw [empty, List.take_zero, F.run_nil]
  | @applied cut later before image _ le folds ih =>
    have split : log.take cut ++ (log.take later).drop cut = log.take later := by
      have parts := List.take_append_drop cut (log.take later)
      rwa [List.take_take, Nat.min_eq_left le] at parts
    rw [folds, ih, ← F.run_append, split]
  | @opened cut before image _ same ih =>
    rw [← reads cut image, same, reads cut before, ih]

/-- The `published` premise of `selected_replay`. Every publication was admitted by an engine that held an image at its
cut with the digest it names. `Committed::apply_publication` is that admission: `roots::on_stream` puts the cut below the
record, and `same_image` compares the digest of the image it holds. -/
theorem published_of_reads {E M I : Type} [DecidableEq D] (F : Fold E M) (digest : Nat → I → D) (view : I → M)
    (decode : E → Option (Published D)) (interpret : D → M) (log : List E) (rows : List (Tail.Read E))
    (reads : ∀ cut image, interpret (digest cut image) = view image)
    (admitted : ∀ row ∈ rows, ∀ p, decode row.entry = some p → p.through < row.position ∧
      ∃ image top, Reads F digest view log p.through image ∧
        sameImage top (digest p.through image) p.root p.fold = true) :
    ∀ row ∈ rows, ∀ p, decode row.entry = some p →
      p.through < row.position ∧ interpret p.fold = F.run (log.take p.through) := by
  intro row mem p named
  obtain ⟨before, image, top, held, same⟩ := admitted row mem p named
  have fold : digest p.through image = p.fold := (of_decide_eq_true same).2
  exact ⟨before, by rw [← fold, reads, held.view_eq reads]⟩

/-- Control: with a digest that does not determine the stored state, a reopened image can miss a record of its cut. -/
theorem unbound_digest_misreads (F : Fold Nat (List Nat)) (run : ∀ log, F.run log = log) :
    Reads F (fun _ (_ : List Nat) => ()) id [7] 1 [] ∧ id [] ≠ F.run ([7].take 1) := by
  have unit : F.unit = [] := F.run_nil.symm.trans (run [])
  have birth : Reads F (fun _ (_ : List Nat) => ()) id [7] 0 [] := .birth unit.symm
  have one : F.op [] (F.run [7]) = [7] := by
    have joined := F.run_append [] [7]
    rw [run [], List.nil_append, run [7]] at joined
    rw [run [7]]
    exact joined.symm
  refine ⟨.opened (before := [7]) (.applied birth (Nat.zero_le 1) one.symm) rfl, ?_⟩
  rw [run]
  simp

/-- Derive the retained page cover and all successful decoding work
from the pass replies. Selection sees the full lookahead before replay
at the requested cut. The object interpretation is required only at
publication cuts. Every suffix position and receipt comes from the
actual delivered pages. -/
theorem selected_replay {E M R : Type} [DecidableEq D] (F : Fold E M) (answer : Nat → E → Option R)
    (decode : E → Option (Published D)) (interpret : D → M)
    (log : List E) (pages : List (Tail.Reply log)) (limit epoch : Nat)
    {target floor last anchor : Nat} {passes : List (Tail.PassReply log)} {future : Bool} {stop : Option Nat}
    {e : Edges (Published D) Unit} {basis : Option (Edges (Published D) Unit)} (image : Installed D)
    (loaded : Tail.readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop))
    (futureOnly : ∀ position, stop = some position → target < position)
    (representable : last < 2 ^ 64)
    (published : ∀ row ∈ pages.flatMap Tail.Reply.reads, ∀ p, decode row.entry = some p →
      p.through < row.position ∧ interpret p.fold = F.run (log.take p.through))
    (found : (native (floor - 1) target (announcements decode (pages.flatMap Tail.Reply.reads))).answer =
      .image anchor future e basis)
    (accepted : accepts image e.imageRoot = true) :
    let rows := pages.flatMap Tail.Reply.reads
    let clipped := rows.take (target - (floor - 1))
    let through := e.imageRoot.through
    let suffix := clipped.drop (through - (floor - 1))
    let out := suffix.map (fun x => (x.position, x.entry))
    let reader : Reader M := ⟨through, epoch, interpret image.fold⟩
    let recovered := replay F reader (out.map (Tail.deliver epoch))
    Tail.extent (floor - 1) target rows.length stop = .complete clipped.length ∧
      rows.length = last - (floor - 1) ∧ clipped.length = target - (floor - 1) ∧
      out.length = target - through ∧ passes.length ≤ last + 2 ∧
      Tail.decoded passes + (passes.filterMap Tail.PassReply.trimmed).length ≤ last ∧
      (passes.flatMap Tail.PassReply.pages).length ≤ Tail.decoded passes ∧
      Tail.decoded passes ≤ (passes.flatMap Tail.PassReply.pages).length * limit ∧
      (∃ discarded, passes.flatMap Tail.PassReply.pages = discarded ++ pages ∧
        Tail.decoded passes = (discarded.flatMap Tail.Reply.reads).length + rows.length) ∧
      pages.length ≤ rows.length ∧ rows.length ≤ pages.length * limit ∧
      recovered.applied = target ∧ Holds F log recovered ∧
      recovered.summary = F.run (log.take target) ∧
      Tail.receipts answer out = (inOrder log epoch (through + 1) (target - through)).filterMap
        (fun d => answer d.position d.entry) := by
  intro rows clipped through suffix out reader recovered
  obtain ⟨lo, hi, _, covered, bounded, cost, decoded, low, high, discarded⟩ :=
    Tail.retained_range loaded
  obtain ⟨cut, release, _⟩ := Tail.retained_extent loaded representable
  have reached := cut.mpr futureOnly
  obtain ⟨_, positions, least, most⟩ := Tail.covered_range _ _ _ pages covered bounded
  have size : rows.length = last - (floor - 1) := by
    simpa only [List.length_map, List.length_range'] using congrArg List.length positions
  have trimmed : clipped.length = target - (floor - 1) := by
    rw [show clipped = rows.take (target - (floor - 1)) from rfl, List.length_take]
    omega
  obtain ⟨⟨a, member, object, _, _⟩, lower, upper, _, _, _, folded, _⟩ := opened image found accepted
  change floor - 1 ≤ through at lower
  change through ≤ target at upper
  have length : suffix.length = target - through := by
    unfold suffix
    rw [List.length_drop, trimmed]
    omega
  refine ⟨?_, size, trimmed, by rw [show out = _ from rfl, List.length_map, length], cost,
    decoded, low, high, by rwa [size], by omega, by omega, ?_⟩
  · rw [trimmed]
    simpa only [ite_eq_left reached] using release
  have backed : ∀ r ∈ rows, Tail.Backed log r := by
    intro r mem
    obtain ⟨p, _, read⟩ := List.mem_flatMap.mp mem
    exact p.backed r read
  have holds : Holds F log reader := by
    obtain ⟨row, mem, named⟩ := List.mem_filterMap.mp member
    obtain ⟨p, read, rfl⟩ := Option.map_eq_some_iff.mp named
    obtain ⟨before, correct⟩ := published row mem p read
    have present := (backed row mem).exact.2.2.2
    have fits := (List.getElem?_eq_some_iff.mp present).1
    change e.imageRoot = p at object
    change e.imageRoot.through ≤ log.length ∧ interpret image.fold = F.run (log.take e.imageRoot.through)
    rw [folded, object]
    exact ⟨by omega, correct⟩
  unfold recovered out
  rcases Nat.eq_or_lt_of_le upper with same | due
  · have empty : suffix = [] := List.eq_nil_of_length_eq_zero (by omega)
    rw [empty, ← same, Nat.sub_self]
    exact ⟨rfl, holds, holds.2, rfl⟩
  · have valid : ∀ r ∈ suffix, Tail.Backed log r :=
      fun r mem => backed r (List.mem_of_mem_take (List.mem_of_mem_drop mem))
    have auth : Tail.Authentic log suffix := fun r mem => (valid r mem).exact.2.2.2
    have indices : suffix.map Tail.Read.position = List.range' (through + 1) (target - through) := by
      unfold suffix clipped rows
      rw [List.map_drop, List.map_take, positions, List.take_range'_of_length_ge (by omega),
        List.drop_range', Nat.mul_one, show floor - 1 + 1 + (through - (floor - 1)) = through + 1 by omega,
        show target - (floor - 1) - (through - (floor - 1)) = target - through by omega]
    have scanned : Tail.scan target (through + 1) suffix = .ok out := by
      apply (Tail.scan_range log target suffix _ _ due
        (fun r mem => valid r (List.mem_of_mem_take mem))).mpr
      rw [Nat.add_sub_add_right, ← length, List.take_length, length]
      exact ⟨indices, rfl⟩
    obtain ⟨applied, sound, result⟩ :=
      Tail.restored F log reader epoch target suffix out holds (Nat.le_refl _) auth scanned
    refine ⟨applied, sound, result, ?_⟩
    exact (by simpa only [Nat.add_sub_add_right] using
      Tail.receipts_preserved answer log epoch target _ suffix out auth scanned)

/-- Recovery from a fresh checkpoint answers as if uninterrupted. The production status
inquiry (`inquiry::answer`, Verus `segment_boundary` `laws::recovered_inquiry`) answers from the
durable summary, the principal and the query alone. The writer recovered through
`selected_replay` holds the fold of the log through the target, and so does the writer that
never stopped, having applied the same log through the same target. So every answer computed
from the summary, including whether the principal may see it, is the uninterrupted answer, for
every principal and every query. The answer includes the write admission the decision
committed: the receipt row holds it beside the body (`ReceiptRow.admission`, the same bytes as
the entry's owner section), so the disclosure an exact retry or `TxStatus` makes is read from
the summary too and needs no retained log entry, which reclamation may have removed
(`retained_log_disclosure_differs`). -/
theorem recovered_answers {E M R P Q A : Type} [DecidableEq D] (F : Fold E M) (answer : Nat → E → Option R)
    (decode : E → Option (Published D)) (interpret : D → M)
    (log : List E) (pages : List (Tail.Reply log)) (limit epoch : Nat)
    {target floor last anchor : Nat} {passes : List (Tail.PassReply log)} {future : Bool} {stop : Option Nat}
    {e : Edges (Published D) Unit} {basis : Option (Edges (Published D) Unit)} (image : Installed D)
    (loaded : Tail.readRetained target limit 1 0 (.target target) [] passes = some (floor, last, pages, stop))
    (futureOnly : ∀ position, stop = some position → target < position)
    (representable : last < 2 ^ 64)
    (published : ∀ row ∈ pages.flatMap Tail.Reply.reads, ∀ p, decode row.entry = some p →
      p.through < row.position ∧ interpret p.fold = F.run (log.take p.through))
    (found : (native (floor - 1) target (announcements decode (pages.flatMap Tail.Reply.reads))).answer =
      .image anchor future e basis)
    (accepted : accepts image e.imageRoot = true)
    (uninterrupted : Reader M) (ran : Holds F log uninterrupted) (reached : uninterrupted.applied = target)
    (inquire : M → P → Q → A) :
    let rows := pages.flatMap Tail.Reply.reads
    let clipped := rows.take (target - (floor - 1))
    let through := e.imageRoot.through
    let suffix := clipped.drop (through - (floor - 1))
    let out := suffix.map (fun x => (x.position, x.entry))
    let reader : Reader M := ⟨through, epoch, interpret image.fold⟩
    let recovered := replay F reader (out.map (Tail.deliver epoch))
    ∀ principal query, inquire recovered.summary principal query =
      inquire uninterrupted.summary principal query := by
  intro rows clipped through suffix out reader recovered principal query
  have summary : recovered.summary = F.run (log.take target) :=
    (selected_replay F answer decode interpret log pages limit epoch image loaded futureOnly
      representable published found accepted).2.2.2.2.2.2.2.2.2.2.2.2.2.1
  rw [summary, ran.2, reached]

/-- Control: an answer that reads the reader's epoch, which recovery does not restore, can
differ between two readers holding the same summary at the same position. Only answers that
are functions of the summary carry over from the uninterrupted writer. -/
theorem epoch_answer_differs :
    let recovered : Reader Unit := ⟨1, 0, ()⟩
    let uninterrupted : Reader Unit := ⟨1, 1, ()⟩
    recovered.applied = uninterrupted.applied ∧ recovered.summary = uninterrupted.summary ∧
      recovered.epoch ≠ uninterrupted.epoch := by
  intro recovered uninterrupted
  exact ⟨rfl, rfl, Nat.zero_ne_one⟩

/-- The admission an entry at `position` committed, as a writer whose log is retained from
`floor` reads it back from that entry: nothing below the floor. -/
def retainedDisclosure (log : List (Option Nat)) (floor position : Nat) : Option Nat :=
  if position < floor then none else (log[position]?).join

/-- Control: a disclosure read from the retained log, not from the summary, can differ between
two readers holding the same summary at the same position, when the recovered reader's log was
reclaimed below the entry that holds the admission. This is the answer the writer gave before the
receipt row carried the admission; `recovered_answers` covers disclosure only because it is now
a function of the summary. -/
theorem retained_log_disclosure_differs :
    let recovered : Reader Unit := ⟨1, 0, ()⟩
    let uninterrupted : Reader Unit := ⟨1, 0, ()⟩
    recovered.applied = uninterrupted.applied ∧ recovered.summary = uninterrupted.summary ∧
      retainedDisclosure [some 7] 1 0 ≠ retainedDisclosure [some 7] 0 0 := by
  intro recovered uninterrupted
  exact ⟨rfl, rfl, by decide⟩

/-- The same bounds are attainable after checkpoint selection and readback.
The only surviving frame announces exactly the requested prefix, after
its last position. Readback accepts the published values, and the fold
recovers without applying that future announcement. -/
theorem selected_sharp {M : Type} [DecidableEq D]
    (F : Fold (Option (Published D)) M) (priorLog : List (Option (Published D)))
    (root : D) (encode : M → D) (interpret : D → M)
    (roundtrip : ∀ m, interpret (encode m) = m)
    (frontier losses epoch : Nat) (time : Int) (fits : priorLog.length < 2 ^ 62)
    (hidden : List (Option (Published D))) :
    let target := priorLog.length
    let pub : Published D := ⟨target, frontier, time, root, encode (F.run priorLog)⟩
    let history := (priorLog ++ [some pub]) ++ hidden
    let stop := if hidden.isEmpty then none else some (target + 2)
    let image : Installed D := ⟨topPage + target, root, root, pub.fold, frontier, time⟩
    let edge : Edges (Published D) Unit := ⟨pub, target, target, []⟩
    ∃ (passes : List (Tail.PassReply history)) (last : Tail.Reply history)
      (attempts : List (Option (Tail.Response history))),
      Tail.readRetained target 1 1 0 (.target target) [] passes =
        some (target + 1, target + 1, [last], stop) ∧
      (native target target (announcements id last.reads)).answer =
        .image target true edge (some edge) ∧
      image.seq < 2 ^ 64 ∧ accepts image pub = true ∧
      Holds F history ⟨target, epoch, interpret image.fold⟩ ∧
      Tail.decoded passes + (passes.filterMap Tail.PassReply.trimmed).length = target + 1 ∧
      passes.length = (target + 1) + 2 ∧ attempts.filterMap id = Tail.responses passes ∧
      (attempts.filter Option.isNone).length = losses ∧
      attempts.length = (target + 1) + 1 + losses := by
  intro target pub history stop image edge
  obtain ⟨passes, last, attempts, loaded, row, work⟩ :=
    Tail.retained_sharp priorLog (some pub) losses hidden
  have found : (native target target (announcements id last.reads)).answer =
      .image target true edge (some edge) := by
    rw [row]
    simp [native, nativeStep, announcements, Opening.place, Opening.Placement.apply,
      Opening.Scan.answer, edge, pub, target]
  have accepted : accepts image pub = true :=
    (accepts_iff _ _).mpr ⟨rfl, rfl, rfl, rfl, Nat.le_refl _, rfl⟩
  have real : image.seq < 2 ^ 64 := by
    change topPage + priorLog.length < 2 ^ 64
    unfold topPage
    omega
  have published : ∀ r ∈ [last].flatMap Tail.Reply.reads, ∀ p, id r.entry = some p →
      p.through < r.position ∧ interpret p.fold = F.run (history.take p.through) := by
    intro r mem p named
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil, row,
      List.mem_singleton] at mem
    subst r
    change some pub = some p at named
    have := Option.some.inj named
    subst p
    simp [history, pub, target, roundtrip, List.append_assoc]
  have selected : (native (target + 1 - 1) target
      (announcements id ([last].flatMap Tail.Reply.reads))).answer =
      .image target true edge (some edge) := by simpa using found
  have fitsLast : target + 1 < 2 ^ 64 := by unfold target; omega
  have result := selected_replay F (fun _ _ => (none : Option Unit)) id interpret
    history [last] 1 epoch image loaded (by split <;> simp) fitsLast published selected accepted
  obtain ⟨_, _, _, _, _, _, _, _, _, _, _, _, held, _⟩ := result
  refine ⟨passes, last, attempts, loaded, found, real, accepted, ?_, work⟩
  simpa [edge, pub, target, replay] using held

end RTDB.Recovery.CheckpointReadback
