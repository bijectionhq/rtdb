import RTDB.System.Compose.CrashRecovery

set_option autoImplicit false

/-!
See spec/writer.allium.

What a fold compares before a checkpoint may name its image. Logkeeper drops a segment on the strength of that image (its
IMAGES premise).

* `Consumed`: the fold that made the image took `seen`, and the packets that carried `seen` end on the digest that the
  checkpoint carries (`log/src/segment_log/consumed.rs` `ImageEnd::admits`, asked by `certify_root`,
  `writerless_boundary` and `park_cold`). `Consumed.packet` is one packet further (`ConsumedTo::extends`), and
  `Consumed.acknowledged` is a whole group of the writer's own, packet by packet.
* `continues` and `names` are the two comparisons in the code (`image_end.rs`, link area `image_end`). `next_opens` and
  `Consumed.named` say what each gives the fold.

That the records of such an image are those of the log is `RecoveredState.Made.exact`. It needs a chain step with no
collision among the inputs that one execution hashed (`ChainInjective`). A step with no collision on any input does not
exist at a fixed width.

`Control.position_is_not_enough` is a checkpoint chosen by position alone.

A packet comes from a verified page or from a quorum's acknowledgement to the writer that sent it. In the second case
the fold takes the records the writer prepared and never reads them back. `Group` is what the seat checked before the
writer applied them: `prepared::bind` (Verus `binds`) gives `whole`, that the packets carry exactly those records in
order, and Logkeeper's `VerifiedPacket` gives `signed`, the chain step each packet was signed over. The writer asks
`continues` itself (`Committed::stand_on_acknowledged`). An acknowledgement that is lost settles through a read of the
keepers, so its records come from a page. A group that is held or cut at a segment's end has more packets, each with
its own chain, and `acknowledged` takes them one at a time. `base` is the state's own segment, so the law applies on
each side of the cut. A state that took a record which no packet names certifies nothing (`ImageEnd::Unnamed`).

By reading: the entry a writer applies from memory is the one its record's bytes decode to, and the chain a segment
opens on is the one its predecessor ended on.

Lean was not run on this file.
-/

namespace RTDB.System.Compose.ImageChain

open CrashRecovery (Image Faithful)

variable {E S C : Type}

def chain (H : C → E → C) (base : C) (records : List E) : C := records.foldl H base

structure Checkpoint (C : Type) where
  through : Nat
  chain : C

/-- `cp` names the chain of the segment that holds the records of `log` after the first `start`. -/
structure Names (H : C → E → C) (base : C) (start : Nat) (log : List E) (cp : Checkpoint C) : Prop where
  above : start ≤ cp.through
  held : cp.through ≤ log.length
  digest : chain H base ((log.take cp.through).drop start) = cp.chain

/-- The fold took `seen` from the state `parent` at `start` and stands on the digest `cp` names. -/
structure Consumed (H : C → E → C) (base : C) (step : S → E → S) (parent : S) (start : Nat) (seen : List E)
    (state : S) (cp : Checkpoint C) : Prop where
  fold : state = seen.foldl step parent
  position : start + seen.length = cp.through
  digest : chain H base seen = cp.chain

/-- A packet that opens on the digest the fold stands on moves it to the digest the packet ends on. -/
theorem Consumed.packet {H : C → E → C} {base : C} {step : S → E → S} {parent : S} {start : Nat} {seen : List E}
    {state : S} {cp : Checkpoint C} (before : Consumed H base step parent start seen state cp) (records : List E) :
    Consumed H base step parent start (seen ++ records) (records.foldl step state)
      ⟨cp.through + records.length, chain H cp.chain records⟩ := by
  refine ⟨?_, ?_, ?_⟩
  · rw [List.foldl_append, ← before.fold]
  · show start + (seen ++ records).length = cp.through + records.length
    rw [List.length_append, ← before.position, Nat.add_assoc]
  · show (seen ++ records).foldl H base = chain H cp.chain records
    rw [List.foldl_append, ← before.digest]
    rfl

/-- A packet a quorum acknowledged: its records and the chain digests its seal carries before and after them. -/
structure Packet (E C : Type) where
  records : List E
  previous : C
  chain : C

/-- The packets of one group of the writer's own that lie in one segment. -/
inductive Group (H : C → E → C) : C → List (Packet E C) → C → Prop where
  | done (at_ : C) : Group H at_ [] at_
  | next {at_ last : C} {packet : Packet E C} {rest : List (Packet E C)} (continues : packet.previous = at_)
      (signed : chain H packet.previous packet.records = packet.chain) (more : Group H packet.chain rest last) :
      Group H at_ (packet :: rest) last

/-- The writer applies the records it prepared, `prepared`, without reading them back. It stands on the digest the last
acknowledgement names, and its state is the fold of exactly the records the keepers hold. -/
theorem Consumed.acknowledged {H : C → E → C} {base : C} {step : S → E → S} {parent : S} {start : Nat}
    {packets : List (Packet E C)} {last : C} :
    ∀ {seen : List E} {state : S} {cp : Checkpoint C} {prepared : List E},
      Consumed H base step parent start seen state cp → Group H cp.chain packets last →
      (packets.map Packet.records).flatten = prepared →
      Consumed H base step parent start (seen ++ prepared) (prepared.foldl step state)
        ⟨cp.through + prepared.length, last⟩ := by
  induction packets with
  | nil =>
    intro seen state cp prepared before group whole
    cases group
    have none : prepared = [] := by simpa using whole.symm
    subst none
    simpa using before
  | cons packet rest ih =>
    intro seen state cp prepared before group whole
    cases group with
    | next continues signed more =>
      have one := before.packet packet.records
      rw [← continues, signed] at one
      have all := ih one more rfl
      have split : prepared = packet.records ++ (rest.map Packet.records).flatten := by simpa using whole.symm
      rw [split, List.foldl_append, List.length_append, ← List.append_assoc, ← Nat.add_assoc]
      exact all

/-! ## The predecessor walk and the image comparisons -/

/-- A seat may look through exactly the named empty predecessor in its retained tail. -/
def followEmpty (base through named candidate : Nat) : Bool :=
  decide (through + 1 = base ∧ named = candidate)

/-- Following a retained segment cannot skip a record or switch to another segment's opening. -/
theorem followed_segment_holds_nothing {base through named candidate : Nat}
    (followed : followEmpty base through named candidate = true) :
    named = candidate ∧ ∀ position : Nat, ¬ (base ≤ position ∧ position ≤ through) := by
  simp only [followEmpty, decide_eq_true_eq] at followed
  obtain ⟨boundary, same⟩ := followed
  refine ⟨same, ?_⟩
  intro position
  omega

/-- The end of a packet: its segment, its last position and the chain there. -/
structure End (C : Type) where
  segment : Nat
  last : Nat
  chain : C

/-- Where a reader stood before a packet. `opens` is the segment and the chain at `last`, or nothing when the packet opens a
segment that continues none. -/
structure Start (C : Type) where
  last : Nat
  opens : Option (Nat × C)

section
variable [DecidableEq C]

/-- `continues` of `image_end.rs`. -/
def continues (last : End C) (start : Start C) (prior : End C) : Bool :=
  decide (prior.last < last.last) && (decide (start.last ≠ prior.last) || match start.opens with
    | none => true
    | some (segment, chain) => decide (segment ≠ prior.segment) || decide (chain = prior.chain))

/-- `names` of `image_end.rs`. -/
def names (last : End C) (segment base through : Nat) (chain : C) : Bool :=
  decide (through = last.last) &&
    if segment = last.segment then decide (chain = last.chain) else decide (through < base)

/-- The next packet of the same segment opens on the digest that the fold stands on. This is `continues` of
`Group.next`. -/
theorem next_opens {last prior : End C} {opening : C}
    (taken : continues last ⟨prior.last, some (prior.segment, opening)⟩ prior = true) : opening = prior.chain := by
  simp [continues] at taken
  exact taken.2

/-- A checkpoint that the comparison admits, on a segment that holds its cut, is the end that the fold stands on. -/
theorem Consumed.named {H : C → E → C} {base : C} {step : S → E → S} {parent : S} {start : Nat} {seen : List E}
    {state : S} {last : End C} {segment first through : Nat} {chain : C}
    (consumed : Consumed H base step parent start seen state ⟨last.last, last.chain⟩)
    (admitted : names last segment first through chain = true) (holds : first ≤ through) :
    Consumed H base step parent start seen state ⟨through, chain⟩ := by
  simp only [names, Bool.and_eq_true, decide_eq_true_eq] at admitted
  obtain ⟨here, rest⟩ := admitted
  by_cases same : segment = last.segment
  · rw [ite_eq_left same] at rest
    have digest := of_decide_eq_true rest
    subst here
    subst digest
    exact consumed
  · rw [ite_eq_right same] at rest
    exact absurd (of_decide_eq_true rest) (Nat.not_lt_of_le holds)

end

namespace Control

/-- The state is the list of records, so a wrong record shows. -/
def keep (state : List Bool) (record : Bool) : List Bool := state ++ [record]

def image : Image (List Bool) Unit := ⟨fun _ => 1, fun _ => [false]⟩

/-- The log holds `true` at position 1. The checkpoint names its chain there. The image folded one record, so it stands at
the checkpoint's position, but the record was another one: a drop at that checkpoint loses an acknowledged write. -/
theorem position_is_not_enough :
    Names keep [] 0 [true] ⟨1, [true]⟩ ∧ image.state () = [false].foldl keep [] ∧ image.cut () = 1 ∧
      ¬ Faithful image keep [] [true] () := by
  refine ⟨⟨Nat.zero_le 1, Nat.le_refl 1, rfl⟩, rfl, rfl, ?_⟩
  intro correct
  have same : [false] = [true] := correct.2
  exact absurd same (by decide)

/-- An acknowledgement over another record 1. The writer applied its own record 2 at the right position, but the packet
opens on a chain the writer does not stand on, so no group carries it. Without `continues` the writer would certify an
image without the record the keepers hold. -/
theorem another_chain_is_no_group (last : List Bool) :
    ¬ Group keep [false] [(⟨[true], [true], [true, true]⟩ : Packet Bool (List Bool))] last := by
  intro group
  cases group with
  | next continues _ _ => exact absurd continues (by decide)

end Control

end RTDB.System.Compose.ImageChain
