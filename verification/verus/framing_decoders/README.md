# Framing decoder proofs

The replica frame decoder preserves the recorded term, the decoded sequence and the complete Prost body.
`decode_chosen_frame` also characterizes structural rejection under the registered Prost and stage-validation contracts.
`decoded_acknowledgement_preserves_body` checks that the recognized body survives the conversion from a frame to an envelope.

The wire proofs bound varints, field numbers, length-delimited payloads and nested groups.
`framing_bounds_project` ties the linked payload bound to the executable end-position check.

The harness verifies the same byte operations used by the Format crate for header splitting, prefix removal and concatenation.
The envelope round-trip lemmas take the generated Prost round-trip properties as explicit premises.
The remaining leaves model whole-buffer Prost calls, stage validation and the placed-attempt codec.
