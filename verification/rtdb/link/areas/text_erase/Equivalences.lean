import RTDB.Link.Generated
import RTDB.Erase.TextErase

namespace RTDB.Link.text_erase

open RTDB.Erase

theorem link_mark_version_spec (txId : Int) :
    mark_version_spec txId = TextErase.markVersion txId := by
  simp only [mark_version_spec, TextErase.markVersion, Int.max_def]
  split <;> split <;> omega

theorem link_still_held_spec (epochs : Bool) (partials : Option Bool) :
    still_held_spec epochs partials ↔ TextErase.held epochs partials := by
  cases epochs <;> simp [still_held_spec, TextErase.held]

theorem link_asks_partials_spec (epochs : Bool) :
    asks_partials_spec epochs ↔ TextErase.asksPartials epochs := by
  simp only [asks_partials_spec, link_still_held_spec, TextErase.asks_exactly_when_needed]

theorem link_corrects_spec (retired : Nat) :
    corrects_spec retired ↔ TextErase.corrects retired := by
  unfold corrects_spec TextErase.corrects
  omega

theorem link_every_live (history : List Bool) :
    every_live history ↔ TextErase.everyLive history := by
  unfold every_live TextErase.everyLive
  constructor
  · intro allLive b member
    obtain ⟨i, present, same⟩ := exists_seqIndex member
    rw [← same]
    exact allLive i present
  · intro allLive i present
    exact allLive _ (seqIndex_mem present)

theorem link_still_live_spec (before live : Bool) :
    still_live_spec before live ↔ TextErase.stillLive before live := by
  simp [still_live_spec, TextErase.stillLive, and_comm]

#print axioms link_mark_version_spec
#print axioms link_still_held_spec
#print axioms link_asks_partials_spec
#print axioms link_corrects_spec
#print axioms link_every_live
#print axioms link_still_live_spec

end RTDB.Link.text_erase
