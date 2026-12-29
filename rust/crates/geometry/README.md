# RTDB geometry adapter

Datum’s `bijection-geometry` owns the geometry kernel, codecs, predicates, and spatial keys.
This crate exposes those types directly and translates spatial read failures into RTDB anomalies.
