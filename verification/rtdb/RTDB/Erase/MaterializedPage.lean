import RTDB.Erase.PageValues
import RTDB.Log.FrameCommitment

/-! An erasure rewrites a page from its opened rows. It takes nothing from the sealed frame that delivered them. -/

namespace RTDB.Log.FrameCommitment

def redactMaterializedPage (hides : Key → RTDB.Core.Coord → Bool)
    (source : SealedFrame Ciphertext × List (RTDB.Core.Temporal.Event Key Value)) :
    List (RTDB.Core.Temporal.Event Key Value) := source.2.map (RTDB.Erase.PageValues.redact hides)

theorem redacting_a_materialized_page_does_not_consume_a_frame
    (hides : Key → RTDB.Core.Coord → Bool) (page : List (RTDB.Core.Temporal.Event Key Value))
    (left right : SealedFrame Ciphertext) :
    redactMaterializedPage hides (left, page) = redactMaterializedPage hides (right, page) := rfl

def encodeMaterializedPatch (encode : Schema → List (RTDB.Core.Temporal.Event Key Value) → Bytes × Bytes)
    (schema : Schema) (metadataLength bodyLength : Nat) (hides : Key → RTDB.Core.Coord → Bool)
    (source : SealedFrame Ciphertext × List (RTDB.Core.Temporal.Event Key Value)) : Bytes :=
  RTDB.Erase.PageValues.reencode encode schema metadataLength bodyLength hides source.2

theorem reencoding_an_arrow_patch_does_not_consume_a_frame
    (encode : Schema → List (RTDB.Core.Temporal.Event Key Value) → Bytes × Bytes)
    (schema : Schema) (metadataLength bodyLength : Nat) (hides : Key → RTDB.Core.Coord → Bool)
    (page : List (RTDB.Core.Temporal.Event Key Value)) (left right : SealedFrame Ciphertext) :
    encodeMaterializedPatch encode schema metadataLength bodyLength hides (left, page) =
      encodeMaterializedPatch encode schema metadataLength bodyLength hides (right, page) := rfl

end RTDB.Log.FrameCommitment
