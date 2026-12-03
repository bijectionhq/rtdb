# Maintenance classification

`is_maintenance` classifies replica records before enqueueing them.
A sequence-zero claim no-op charges maintenance in unfenced mode when it carries neither a source position nor a placed reservation.
A resolved transaction charges maintenance when the decoder identifies its terminal as fenced.
The Verus laws check both classifications using the production function.

The linked `remaining_checkpoint_records` function retains the accounting model for the former ordered prepare and publish checkpoint protocol.
The active classifier follows the catalog cutover in `de56b56a10`.
