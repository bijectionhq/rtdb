//! A transaction's record and receipt as the tx outcome/retry family's protobuf messages (Pass B §3.3, I04-05).
//!
//! A record's bytes are its `rtdb.tx.TransactionRecord` message, which its entry's `TxBatch` section embeds and a
//! cross-shard share carries whole; a receipt row's body is its `rtdb.tx.StoredReceipt` message. Neither carries a
//! version byte: the family's schema identity is the `TxBatch` section's derived `SchemaId`, which a leader admits
//! through `SchemaAdmitted` before it writes the family.

use prost::Message;
use rtdb_tx_contract::proto;
use rtdb_storage_encoding::{coord::{LogCut, LogId}, id::Iid};

use {
    rtdb_submit::submit::{Evidence, Head},
    crate::family::{self, array, entity_id, entity_id_of, fields, fields_of, iid_of, interval, interval_of, placement, placement_of, refusal::{adapter_refusal, adapter_refusal_of}, required, table_of, table_ref, timestamp_of, typed::{add_result, add_result_of}},
};

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outcome_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wire_step;
use outcome_step::AdmissionRoute;

impl TransactionRecord {
    /// The record's `rtdb.tx.TransactionRecord` message. An admitted transaction needs its request, and its
    /// receipt carries no adapter evidence: the submit frame the record carries restores it.
    pub fn encode(&self) -> Result<Bytes> {
        let Self::Tx(tx) = self;
        encode_tx(tx).map(Bytes::from)
    }

    /// Hash the bytes of [`Self::encode`] after an existing prefix without retaining a copy of the record.
    pub fn digest_encoded(&self, prefix: Sha256) -> Result<[u8; 32]> {
        let Self::Tx(tx) = self;
        wire_encode::digest_tx(tx, prefix)
    }

    /// The record [`TransactionRecord::encode`] encoded, its adapter evidence restored from the submit frame it carries,
    /// refusing one whose request does not bind its receipt's key and admission time.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (fingerprint, payload, tail) = recorded::split_record(bytes)
            .ok_or_else(|| family::invalid("Malformed transaction fingerprint or receipt field"))?;
        let message: proto::TransactionRecord = family::decode(tail)?;
        check_record_tail(&message)?;
        Self::from_record_parts(fingerprint, payload, message)
    }

    /// TxBatch has already checked the complete canonical protobuf encoding, including field order.
    /// Only the receipt needs its wire image for the common origin and answer parser.
    pub(super) fn from_batch_record(mut message: proto::TransactionRecord) -> Result<Self> {
        let fingerprint = message.fingerprint.take();
        let payload = message.receipt.take().map(|receipt| receipt.encode_to_vec());
        check_record_tail(&message)?;
        Self::from_record_parts(fingerprint.as_deref(), payload.as_deref(), message)
    }

    fn from_record_parts(
        fingerprint: Option<&[u8]>, payload: Option<&[u8]>, message: proto::TransactionRecord,
    ) -> Result<Self> {
        let metadata = record_metadata(message.metadata)?;
        let mut receipt = receipt_of(required(payload, "a receipt")?)?;
        let opened = adopt_frame(&mut receipt, message.adapter_frame.as_deref())?;
        let request = RecordedRequest::from_log(required(message.recorded_request, "a record's request")?);
        let dated_units = message.dated_units.into_iter()
            .map(|unit| dated_work::unit_from_message(unit, &receipt)).collect::<Result<_>>()?;
        let receipt_units = receipt_units_of(message.receipt_units_count, message.receipt_units)?;
        let ended_labels = ended_labels_of(message.ended_labels_count, message.ended_labels)?;
        let fingerprint = required(fingerprint, "a record's fingerprint")?.try_into()
            .map_err(|_| family::invalid("A tx outcome record's fingerprint is not 32 bytes"))?;
        let mut effects = Vec::with_capacity(message.effects.len());
        for effect in message.effects { effects.push(effect_of(effect)?); }
        let tx = ResolvedTransact {
            fingerprint,
            receipt,
            metadata,
            dated_units,
            receipt_units,
            ended_labels,
            effects,
            receipt_namespace: message.receipt_namespace.map(|namespace| array(namespace, "receipt namespace")).transpose()?,
            admitted_at: timestamp_of(message.admitted_at, "a record's admission time")?,
            census_moment: timestamp_of(message.commit_ts, "a record's census moment")?,
            request: Some(request),
            adapter_frame: message.adapter_frame,
            opened,
            appended: None,
        };
        tx.validate_admission()?;
        tx.check_unit_mints(tx.dated_units())?;
        Ok(Self::Tx(tx))
    }
}

fn record_metadata(message: Option<proto::TransactionMetadata>) -> Result<Metadata> {
    match message {
        Some(meta) => Metadata::of_message(meta),
        None => Ok(Metadata::default()),
    }
}

fn check_record_tail(message: &proto::TransactionRecord) -> Result<()> {
    refuse_extensions(message)?;
    if !wire_step::clean_tail(message.fingerprint.is_some(), message.receipt.is_some()) {
        return Err(family::invalid("Repeated or out-of-order transaction fingerprint or receipt"));
    }
    Ok(())
}

fn retired_effect_kind(effect: &proto::Effect) -> bool {
    use proto::effect::Kind;
    matches!(effect.kind, Some(Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_)))
}

fn refuse_extensions(message: &proto::TransactionRecord) -> Result<()> {
    let retired_receipt = message.receipt_namespace.as_deref() == Some(crate::anchors::anchor_namespace().as_slice());
    let retired_effect = message.effects.iter().any(retired_effect_kind);
    if outcome_step::extends_record(message.text_erase.is_some(), message.row_addresses.is_some(), retired_receipt, retired_effect) {
        return Err(rtdb_format_keys::log_record::extension_unsupported());
    }
    if message.authority.is_some() {
        return Err(invalid_record());
    }
    Ok(())
}

/// Restores the adapter evidence of a receipt, which states none itself, from the submit frame of its record.
fn adopt_frame(receipt: &mut Receipt, frame: Option<&[u8]>) -> Result<opened::Opened> {
    if receipt.adapter.is_some() {
        return Err(invalid_record());
    }
    let Some(bytes) = frame else { return Ok(opened::Opened::default()); };
    let (opened, evidence) = opened::Opened::from_logged_frame(bytes)?;
    receipt.adapter = Some(evidence);
    check_adapter_receipt(receipt)?;
    Ok(opened)
}

/// One encoding per set: strictly ascending, so every replica's receipt row and fold digest agree.
fn receipt_units_of(count: Option<u64>, units: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    let units = family::listed(count, units, "the units of a receipt")?;
    if !units.is_sorted_by(|left, right| left < right) {
        return Err(invalid_record());
    }
    Ok(units.into_iter().collect())
}

/// Each names a label by its digest, or is the unknown label. No record spells one, because it outlives an erase.
fn ended_labels_of(count: Option<u64>, labels: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    let labels = family::listed(count, labels, "the ended labels")?;
    if !labels.is_sorted_by(|left, right| left < right) || labels.iter().any(|label| !outcome_step::label_length(label.len())) {
        return Err(invalid_record());
    }
    Ok(labels.into_iter().collect())
}

pub(super) fn trust_message(edit: &rtdb_fold_persisted::history::TrustRevocations) -> proto::TrustRevocations {
    proto::TrustRevocations { rows: edit.rows().iter().map(|row| proto::TerminalPrincipalRevocation {
        cell: row.cell().to_owned(),
        principal: row.principal().to_vec(),
        revocation_id: row.revocation_id().as_bytes().to_vec(),
    }).collect() }
}

pub(super) fn trust_of(message: proto::TrustRevocations) -> Result<rtdb_fold_persisted::history::TrustRevocations> {
    let rows = message.rows.into_iter().map(|row| {
        let principal = array(row.principal, "revoked principal")?;
        let id = uuid::Uuid::from_slice(&row.revocation_id).map_err(|_| invalid_record())?;
        rtdb_domain::principal_revocation::TerminalPrincipalRevocation::new(row.cell, principal, id)
    }).collect::<Result<_>>()?;
    rtdb_fold_persisted::history::TrustRevocations::new(rows)?.ok_or_else(invalid_record)
}

impl ResolvedTransact {
    pub(crate) fn is_router_retirement(&self) -> bool {
        use crate::typed::routers::router_namespace;
        outcome_step::router_retirement(
            self.receipt_namespace == Some(router_namespace()),
            || self.validate_admission().is_ok(),
            || self.retires_generation(),
        )
    }

    fn retires_generation(&self) -> bool {
        use rtdb_fold_persisted::router_rows::decode_generation;
        use rtdb_index::generation::{RouterGenerationState, router_generations_table};

        let [Effect::Put { table, cells, .. }] = self.effects.as_slice() else { return false; };
        *table == router_generations_table() && decode_generation(cells).is_ok_and(|generation|
            matches!(generation.state(), RouterGenerationState::Retired { .. }))
    }

    pub(super) fn validate_admission(&self) -> Result<()> {
        let named = |namespace: [u8; 32]| self.receipt_namespace == Some(namespace);
        match outcome_step::admission_route(
            named(crate::request::resolution_namespace()),
            named(crate::typed::routers::router_namespace()),
            named(crate::anchors::anchor_namespace()),
        ) {
            AdmissionRoute::Resolution => super::decide::resolve::validate_admission(self),
            AdmissionRoute::Router => super::decide::router::validate_admission(self),
            AdmissionRoute::Retired => Err(rtdb_format_keys::log_record::extension_unsupported()),
            AdmissionRoute::Ordinary => self.validate_request(),
        }
    }

    fn validate_request(&self) -> Result<()> {
        if self.request.is_some() {
            // The whole of it, so a record that carries more than its answer keeps is refused here.
            let key = &self.decoded_request().map_err(|_| invalid_record())?.key;
            let frame = self.submit_frame()?.map(|frame| (frame.observed().0, frame.time().0));
            if !outcome_step::request_binding(*key == self.receipt.key, self.admitted_at.0, self.receipt.system_time.0, frame) {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}

/// Encodes `tx` for an entry's `TxBatch` payload without cloning `tx` or `tx.receipt`:
/// owner sections carry metadata and write admission outside the batch.
pub(super) fn record_for_entry(tx: &ResolvedTransact) -> Result<proto::TransactionRecord> {
    let mut record = record_fields(tx, false)?;
    let (length, write) = receipt_writer(&tx.receipt, false)?;
    let receipt = write(Vec::with_capacity(length)).ok_or_else(|| {
        Anomaly::from_code(crate::errors::RECORD_ENCODING, "Cannot encode the declared receipt length")
    })?;
    record.fingerprint = Some(tx.fingerprint.to_vec());
    record.receipt = Some(family::decode(&receipt)?);
    Ok(record)
}

fn record_fields(tx: &ResolvedTransact, include_metadata: bool) -> Result<proto::TransactionRecord> {
    let Some(request) = &tx.request else {
        return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admitted transaction needs its request"));
    };
    tx.check_unit_mints(tx.dated_units())?;
    Ok(proto::TransactionRecord {
        fingerprint: None, receipt: None,
        metadata: if include_metadata { tx.metadata.message()? } else { None },
        effects: tx.effects.iter().map(effect).collect(),
        receipt_namespace: tx.receipt_namespace.map(|namespace| namespace.to_vec()),
        admitted_at: Some(tx.admitted_at.0),
        // Field 7 retains its original descriptor name and schema identity.
        commit_ts: Some(tx.census_moment.0),
        adapter_frame: tx.adapter_frame.clone(),
        text_erase: None,
        row_addresses: None,
        authority: None,
        dated_units: tx.dated_units().iter().map(dated_work::unit_message).collect(),
        receipt_units_count: outcome_step::declared_count(tx.receipt_units.len()),
        ended_labels_count: outcome_step::declared_count(tx.ended_labels.len()),
        receipt_units: tx.receipt_units.iter().cloned().collect(),
        ended_labels: tx.ended_labels.iter().cloned().collect(),
        recorded_request: Some(request.as_bytes().to_vec()),
    })
}

mod wire_encode {
    use super::*;
    use super::wire_step::{
        entry_len, number_len, payload_len, signed_len, timestamp_len, write_header, write_number, write_payload, write_signed,
    };
    use prost::encoding::{WireType, encode_key, key_len};
    use rtdb_storage_encoding::{list_value::ListView, logical::TimeUnit};

    #[inline]
    fn time_unit_code(unit: TimeUnit) -> u64 {
        match unit {
            TimeUnit::Second => proto::TimeUnit::Second as i32 as u64,
            TimeUnit::Millisecond => proto::TimeUnit::Millisecond as i32 as u64,
            TimeUnit::Microsecond => proto::TimeUnit::Microsecond as i32 as u64,
            TimeUnit::Nanosecond => proto::TimeUnit::Nanosecond as i32 as u64,
        }
    }

    /// Small fields go into the current buffer. A destination can consume a borrowed payload directly.
    trait Destination {
        fn buffer(&mut self, room: usize) -> &mut Vec<u8>;
        fn payload(&mut self, tag: u32, bytes: &[u8]);

        // A tag and a varint each fit in at most ten bytes.
        fn header(&mut self, tag: u32, size: usize) { write_header(tag, size, self.buffer(20)); }
        fn number(&mut self, tag: u32, value: u64) { write_number(tag, value, self.buffer(20)); }
        fn signed(&mut self, tag: u32, value: i64) { write_signed(tag, value, self.buffer(20)); }
    }

    impl Destination for Vec<u8> {
        fn buffer(&mut self, _: usize) -> &mut Vec<u8> { self }
        fn payload(&mut self, tag: u32, bytes: &[u8]) { write_payload(tag, bytes, self); }
    }

    /// Reuse the envelope buffer for small fields. A large borrowed field goes straight to the digest.
    struct RecordDigest {
        hash: Sha256,
        chunk: Vec<u8>,
        emitted: usize,
    }

    impl RecordDigest {
        fn flush(&mut self) {
            self.hash.update(&self.chunk);
            self.emitted = self.emitted.saturating_add(self.chunk.len());
            self.chunk.clear();
        }

        fn holds(&self, size: usize) -> bool { wire_step::chunk_holds(self.chunk.len(), self.chunk.capacity(), size) }
    }

    impl Destination for RecordDigest {
        fn buffer(&mut self, room: usize) -> &mut Vec<u8> {
            if !self.holds(room) {
                self.flush();
                self.chunk.reserve_exact(room);
            }
            &mut self.chunk
        }

        fn payload(&mut self, tag: u32, bytes: &[u8]) {
            self.header(tag, bytes.len());
            if self.holds(bytes.len()) {
                self.chunk.extend_from_slice(bytes);
            } else {
                self.flush();
                self.hash.update(bytes);
                self.emitted = self.emitted.saturating_add(bytes.len());
            }
        }
    }

    // Measurement and emission visit the same fields in the same order.
    enum Output<'a, W> {
        Measure(&'a mut usize),
        Write(&'a mut W),
    }

    impl<W: Destination> Output<'_, W> {
        fn payload_field(&mut self, tag: u32, bytes: &[u8]) {
            match self {
                Self::Measure(len) => **len = len.saturating_add(payload_len(tag, bytes.len())),
                Self::Write(buf) => buf.payload(tag, bytes),
            }
        }

        fn number_field(&mut self, tag: u32, value: u64) {
            match self {
                Self::Measure(len) => **len = len.saturating_add(number_len(tag, value)),
                Self::Write(buf) => buf.number(tag, value),
            }
        }

        fn signed_field(&mut self, tag: u32, value: i64) {
            match self {
                Self::Measure(len) => **len = len.saturating_add(signed_len(tag, value)),
                Self::Write(buf) => buf.signed(tag, value),
            }
        }

        fn message_field(&mut self, tag: u32, message: &impl Message) {
            let size = message.encoded_len();
            match self {
                Self::Measure(len) => **len = len.saturating_add(payload_len(tag, size)),
                Self::Write(buf) => {
                    buf.header(tag, size);
                    message.encode_raw(buf.buffer(size));
                }
            }
        }

        fn nested(&mut self, tag: u32, fields: impl Fn(&mut Output<'_, W>) -> Option<()>) -> Option<()> {
            let mut size = 0;
            fields(&mut Output::Measure(&mut size))?;
            match self {
                Self::Measure(len) => **len = len.saturating_add(payload_len(tag, size)),
                Self::Write(buf) => {
                    buf.header(tag, size);
                    fields(self)?;
                }
            }
            Some(())
        }

        fn value_fields(&mut self, value: &Value) -> Option<()> {
            match value {
                Value::Undefined => self.payload_field(1, &[]),
                Value::Null => self.payload_field(2, &[]),
                Value::Bool(b) => self.number_field(3, u64::from(*b)),
                Value::I64(n) => self.signed_field(7, *n),
                Value::F32(v) => self.fixed_field(13, WireType::ThirtyTwoBit, &v.to_bits().to_le_bytes()),
                Value::F64(v) => self.fixed_field(14, WireType::SixtyFourBit, &v.to_bits().to_le_bytes()),
                Value::Utf8(s) => self.payload_field(15, s.as_bytes()),
                Value::Binary(b) => self.payload_field(16, b),
                Value::FixedSizeBinary(b) => self.payload_field(17, b),
                Value::Decimal(d) => self.nested(18, |out| {
                    out.payload_field(1, &d.unscaled);
                    out.signed_field(2, i64::from(d.precision));
                    out.signed_field(3, i64::from(d.scale));
                    out.number_field(4, u64::from(d.bit_width));
                    Some(())
                })?,
                Value::Timestamp { value, unit, timezone, .. } => self.timestamp_field(*value, time_unit_code(*unit), timezone.as_deref()),
                Value::Keyword(v) => self.payload_field(29, v.as_str().as_bytes()),
                Value::Uuid(v) => self.payload_field(30, v),
                Value::Uri(v) => self.payload_field(31, v.as_bytes()),
                Value::List(items) => self.nested(35, |out| out.list_items(items.view()))?,
                Value::Set(items) => self.nested(36, |out| out.list_items(ListView::Values(items)))?,
                Value::Map { entries, sorted } => self.nested(37, |out| out.map_items(entries, *sorted))?,
                Value::FixedSizeList(items) => self.nested(38, |out| out.list_items(items.view()))?,
                Value::Struct(fields) => self.struct_field(40, fields)?,
                // The generated messages for the remaining scalar leaves own no buffers.
                Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::U8(_) | Value::U16(_) | Value::U32(_)
                | Value::U64(_) | Value::F16(_) | Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_)
                | Value::Time { .. } | Value::Duration { .. } | Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
                | Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. } | Value::Oid(_)
                | Value::RegClass(_) | Value::RegProc(_) | Value::TimestampTzRange(_) => self.scalar_fields(value),
            }
            Some(())
        }

        fn fixed_field(&mut self, tag: u32, wire: WireType, bytes: &[u8]) {
            match self {
                Self::Measure(len) => **len = len.saturating_add(key_len(tag) + bytes.len()),
                Self::Write(buf) => {
                    let buf = buf.buffer(key_len(tag) + bytes.len());
                    encode_key(tag, wire, buf);
                    buf.extend_from_slice(bytes);
                }
            }
        }

        fn scalar_fields(&mut self, value: &Value) {
            let message = family::value_of(value);
            match self {
                Self::Measure(len) => **len = len.saturating_add(message.encoded_len()),
                Self::Write(buf) => message.encode_raw(buf.buffer(message.encoded_len())),
            }
        }

        fn timestamp_field(&mut self, value: i64, unit: u64, zone: Option<&str>) {
            let inner = timestamp_len(value, unit, zone.map(str::len));
            match self {
                Self::Measure(len) => **len = len.saturating_add(payload_len(23, inner)),
                Self::Write(buf) => {
                    buf.header(23, inner);
                    buf.signed(1, value);
                    buf.number(2, unit);
                    if let Some(tz) = zone { buf.payload(3, tz.as_bytes()); }
                }
            }
        }

        fn list_items(&mut self, view: ListView<'_>) -> Option<()> {
            for i in 0..view.len() {
                if let Some(bytes) = view.binary(i) {
                    match self {
                        Self::Measure(len) => **len = len.saturating_add(wire_step::binary_item_len(bytes.len())),
                        Self::Write(buf) => {
                            buf.header(1, payload_len(16, bytes.len()));
                            buf.payload(16, bytes);
                        }
                    }
                } else if let Some(text) = view.utf8(i) {
                    self.nested(1, |out| {
                        out.payload_field(15, text.as_bytes());
                        Some(())
                    })?;
                } else {
                    let item = view.get(i)?;
                    self.nested(1, |out| out.value_fields(&item))?;
                }
            }
            Some(())
        }

        fn map_items(&mut self, entries: &[(Value, Value)], sorted: bool) -> Option<()> {
            for (key, value) in entries {
                self.nested(1, |entry| {
                    entry.nested(1, |out| out.value_fields(key))?;
                    entry.nested(2, |out| out.value_fields(value))
                })?;
            }
            self.number_field(2, u64::from(sorted));
            Some(())
        }

        fn struct_field(&mut self, tag: u32, cells: &StructFields<Value>) -> Option<()> {
            let size = fields_len(cells)?;
            match self {
                Self::Measure(len) => **len = len.saturating_add(payload_len(tag, size)),
                Self::Write(buf) => write_fields(tag, size, cells, *buf)?,
            }
            Some(())
        }
    }

    fn value_body_len(value: &Value) -> Option<usize> {
        let mut len = 0;
        Output::<Vec<u8>>::Measure(&mut len).value_fields(value)?;
        Some(len)
    }

    fn fields_len(cells: &StructFields<Value>) -> Option<usize> {
        let mut fields_len = 0usize;
        for (name, val) in cells {
            let v_len = value_body_len(val)?;
            let f_len = entry_len(name.len(), v_len);
            fields_len = wire_step::extend_fields_len(fields_len, f_len);
        }
        Some(fields_len)
    }

    struct PutSizes {
        put_len: usize,
        table_len: usize,
        valid_len: usize,
        fields_len: usize,
        field_start: usize,
        field_count: usize,
    }

    fn measure_put_effect(
        table: &TableRef, valid: Interval, cells: &StructFields<Value>, field_v_lens: &mut Vec<usize>,
    ) -> Option<PutSizes> {
        let table_len = payload_len(1, table.schema.len()).saturating_add(payload_len(2, table.table.len()));
        let valid_len = signed_len(1, valid.lower().0) + signed_len(2, valid.upper().0);
        let field_start = field_v_lens.len();
        let mut fields_len = 0usize;
        for (name, val) in cells {
            let v_len = value_body_len(val)?;
            field_v_lens.push(v_len);
            let f_len = entry_len(name.len(), v_len);
            fields_len = wire_step::extend_fields_len(fields_len, f_len);
        }
        let put_len = wire_step::put_body_len(table_len, valid_len, fields_len);
        Some(PutSizes { put_len, table_len, valid_len, fields_len, field_start, field_count: cells.len() })
    }

    fn write_put_effect_sized(
        table: &TableRef, valid: Interval, cells: &StructFields<Value>, sizes: &PutSizes, v_lens: &[usize],
        buf: &mut impl Destination,
    ) -> Option<()> {
        let effect_len = payload_len(1, sizes.put_len);
        buf.header(4, effect_len);
        buf.header(1, sizes.put_len);
        buf.header(1, sizes.table_len);
        buf.payload(1, table.schema.as_bytes());
        buf.payload(2, table.table.as_bytes());
        buf.header(2, sizes.valid_len);
        buf.signed(1, valid.lower().0);
        buf.signed(2, valid.upper().0);
        write_fields_with_lens(3, sizes.fields_len, cells, v_lens, buf)
    }

    fn write_fields_with_lens(
        tag: u32, size: usize, cells: &StructFields<Value>, v_lens: &[usize], buf: &mut impl Destination,
    ) -> Option<()> {
        buf.header(tag, size);
        for ((name, val), &v_len) in cells.iter().zip(v_lens) {
            let f_len = entry_len(name.len(), v_len);
            buf.header(1, f_len);
            buf.payload(1, name.as_bytes());
            buf.header(2, v_len);
            Output::Write(&mut *buf).value_fields(val)?;
        }
        Some(())
    }

    fn write_fields(tag: u32, size: usize, cells: &StructFields<Value>, buf: &mut impl Destination) -> Option<()> {
        buf.header(tag, size);
        for (name, val) in cells {
            let v_len = value_body_len(val)?;
            let f_len = entry_len(name.len(), v_len);
            buf.header(1, f_len);
            buf.payload(1, name.as_bytes());
            buf.header(2, v_len);
            Output::Write(&mut *buf).value_fields(val)?;
        }
        Some(())
    }

    struct Tail<'a> {
        tx: &'a ResolvedTransact,
        request: &'a [u8],
        metadata: Option<proto::TransactionMetadata>,
        dated: Vec<proto::DatedUnitAdmission>,
        other: Vec<proto::Effect>,
        put_sizes: Vec<PutSizes>,
        field_v_lens: Vec<usize>,
    }

    impl Tail<'_> {
        fn visit(&self, out: &mut Output<'_, impl Destination>) -> Option<()> {
            if let Some(meta) = &self.metadata { out.message_field(3, meta); }
            self.effect_fields(out)?;
            if let Some(ns) = &self.tx.receipt_namespace { out.payload_field(5, ns); }
            out.signed_field(6, self.tx.admitted_at.0);
            out.signed_field(7, self.tx.census_moment.0);
            if let Some(frame) = &self.tx.adapter_frame { out.payload_field(9, frame); }
            self.unit_fields(out);
            Some(())
        }

        fn effect_fields(&self, out: &mut Output<'_, impl Destination>) -> Option<()> {
            let mut other = self.other.iter();
            let mut puts = self.put_sizes.iter();
            for entry in &self.tx.effects {
                if let Effect::Put { table, valid, cells } = entry {
                    let sizes = puts.next()?;
                    match out {
                        Output::Measure(len) => **len = len.saturating_add(wire_step::put_field_len(sizes.put_len)),
                        Output::Write(buf) => {
                            let v_lens = self.field_v_lens.get(sizes.field_start..sizes.field_start + sizes.field_count)?;
                            write_put_effect_sized(table, *valid, cells, sizes, v_lens, *buf)?;
                        }
                    }
                } else {
                    out.message_field(4, other.next()?);
                }
            }
            wire_step::consumed_effects(other.len()).then_some(())
        }

        fn unit_fields(&self, out: &mut Output<'_, impl Destination>) {
            for unit in &self.dated { out.message_field(14, unit); }
            for unit in &self.tx.receipt_units { out.payload_field(15, unit); }
            for label in &self.tx.ended_labels { out.payload_field(16, label); }
            out.payload_field(17, self.request);
            self.count_fields(out);
        }

        fn count_fields(&self, out: &mut Output<'_, impl Destination>) {
            if let Some(n) = outcome_step::declared_count(self.tx.receipt_units.len()) { out.number_field(19, n); }
            if let Some(n) = outcome_step::declared_count(self.tx.ended_labels.len()) { out.number_field(20, n); }
        }
    }

    fn transaction_length_error() -> Anomaly {
        Anomaly::from_code(crate::errors::RECORD_ENCODING, "Cannot encode the declared transaction length")
    }

    fn measured_tail(tx: &ResolvedTransact) -> Result<(Tail<'_>, usize)> {
        let Some(request) = &tx.request else {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admitted transaction needs its request"));
        };
        tx.check_unit_mints(tx.dated_units())?;
        let mut put_count = 0usize;
        let mut total_fields = 0usize;
        for entry in &tx.effects {
            if let Effect::Put { cells, .. } = entry {
                put_count += 1;
                total_fields += cells.len();
            }
        }
        let mut put_sizes = Vec::with_capacity(put_count);
        let mut field_v_lens = Vec::with_capacity(total_fields);
        let mut other = Vec::with_capacity(tx.effects.len() - put_count);
        for entry in &tx.effects {
            if let Effect::Put { table, valid, cells } = entry {
                put_sizes.push(measure_put_effect(table, *valid, cells, &mut field_v_lens).ok_or_else(transaction_length_error)?);
            } else {
                other.push(effect(entry));
            }
        }
        let tail = Tail {
            tx, request: request.as_bytes(), metadata: tx.metadata.message()?,
            dated: tx.dated_units().iter().map(dated_work::unit_message).collect(),
            other, put_sizes, field_v_lens,
        };
        let mut tail_len = 0;
        tail.visit(&mut Output::<Vec<u8>>::Measure(&mut tail_len)).ok_or_else(transaction_length_error)?;
        Ok((tail, tail_len))
    }

    #[test]
    fn borrowed_payloads_do_not_grow_the_receipt_buffer() {
        let mut digest = RecordDigest { hash: Sha256::new(), chunk: Vec::with_capacity(96), emitted: 0 };
        let original = digest.chunk.capacity();
        let mut contiguous = Vec::new();
        for size in [0, 94, 95, 96, 127, 128, 16_384, 1] {
            let value = vec![0x81; size];
            digest.payload(16, &value);
            contiguous.payload(16, &value);
            assert_eq!(digest.chunk.capacity(), original);
        }
        digest.flush();
        assert_eq!(digest.emitted, contiguous.len());
        assert_eq!(digest.hash.finalize(), Sha256::digest(&contiguous));
    }

    pub(super) fn digest_tx(tx: &ResolvedTransact, hash: Sha256) -> Result<[u8; 32]> {
        let (tail, tail_len) = measured_tail(tx)?;
        let (length, write) = receipt_writer(&tx.receipt, false)?;
        let chunk = recorded::encode_record(&tx.fingerprint, length, 0, write, Some).ok_or_else(transaction_length_error)?;
        let expected = wire_step::record_size(chunk.len(), tail_len).ok_or_else(transaction_length_error)?;
        let mut digest = RecordDigest { hash, chunk, emitted: 0 };
        tail.visit(&mut Output::Write(&mut digest)).ok_or_else(transaction_length_error)?;
        digest.flush();
        if !wire_step::whole_record(digest.emitted, expected) { return Err(transaction_length_error()); }
        Ok(digest.hash.finalize().into())
    }

    pub(super) fn encode_tx_direct(tx: &ResolvedTransact) -> Result<Vec<u8>> {
        let (tail, tail_len) = measured_tail(tx)?;
        let (length, write) = receipt_writer(&tx.receipt, false)?;
        recorded::encode_record(&tx.fingerprint, length, tail_len, write, |mut bytes| {
            tail.visit(&mut Output::Write(&mut bytes))?;
            Some(bytes)
        }).ok_or_else(transaction_length_error)
    }
}

fn encode_tx(tx: &ResolvedTransact) -> Result<Vec<u8>> {
    wire_encode::encode_tx_direct(tx)
}

// Freeze each generated payload once so sizing and emission share the same bytes.
fn adapter_bytes(message: answer::Adapter<proto::adapter_evidence::Applied, proto::AdapterRefusal>) -> answer::Adapter<Vec<u8>> {
    match message {
        answer::Adapter::Applied(body) => answer::Adapter::Applied(body.encode_to_vec()),
        answer::Adapter::Refused(body) => answer::Adapter::Refused(body.encode_to_vec()),
    }
}

/// Both durable owners borrow the key and any failed guard ordinals.
/// Only the retained row carries adapter evidence alongside the outcome.
pub(super) fn receipt_writer(
    receipt: &Receipt, include_adapter: bool,
) -> Result<(usize, impl FnOnce(Vec<u8>) -> Option<Vec<u8>> + '_)> {
    let origin = recorded::Origin {
        key: receipt.key.as_bytes(),
        database: receipt.basis.database_id(),
        position: receipt.basis.position(),
        time: receipt.system_time.0,
    };
    check_adapter_receipt(receipt)?;
    let answer = answer_writer::Writer {
        outcome: decision(&receipt.outcome)?,
        erasure: receipt.erasure.map(|time| time.0),
        adapter: if include_adapter { receipt.adapter.as_ref().map(adapter_message).transpose()?.map(adapter_bytes) } else { None },
    };
    let length = answer.receipt_len(origin).ok_or_else(|| {
        Anomaly::from_code(crate::errors::RECORD_ENCODING, "The receipt exceeds this platform's size limit")
    })?;
    Ok((length, move |bytes| answer.write(origin, bytes)))
}

/// Independent schema encoding for byte comparisons in the regression suite.
#[cfg(test)]
pub(super) fn receipt(receipt: &Receipt) -> Result<proto::Receipt> {
    check_adapter_receipt(receipt)?;
    Ok(proto::Receipt {
        key: Some(receipt.key.as_bytes().to_vec()),
        basis: Some(family::cut(receipt.basis)),
        system_time: Some(receipt.system_time.0),
        outcome: Some(outcome(&receipt.outcome)?),
        erasure: receipt.erasure.map(|time| time.0),
        adapter: receipt.adapter.as_ref().map(evidence).transpose()?,
    })
}

// A stored row and a frame reconstructed during replay must tell one
// story. Reject contradictions before encoding drops the redundant head
// or a reader projects the adapter answer without the native outcome.
pub(super) fn check_adapter_receipt(receipt: &Receipt) -> Result<()> {
    if receipt.is_request_local() { return Err(invalid_record().with_prior_use_unknown()); }
    let Some(answer) = &receipt.adapter else { return Ok(()) };
    check_recorded_answer(receipt, answer)
}

fn check_recorded_answer(receipt: &Receipt, answer: &Evidence) -> Result<()> {
    use answer::Adapter;
    let evidence = match answer {
        Evidence::Applied { .. } => Adapter::Applied(answer),
        Evidence::Refused(cause) => Adapter::Refused(cause),
        Evidence::Validated { .. } | Evidence::Unrecorded(_) => return Err(invalid_record().with_prior_use_unknown()),
    };
    check_answer_pair(receipt, evidence)
}

fn check_answer_pair(receipt: &Receipt, evidence: answer::Adapter<&Evidence, &rtdb_submit::submit::Refusal>) -> Result<()> {
    use answer::Adapter;
    let agrees = match receipt.outcome.paired(evidence) {
        Some(Adapter::Applied(applied)) => applied.matches_recorded_head(evidence_head(receipt.timed_cut())),
        Some(Adapter::Refused((error, cause))) => outcome_step::consistent_refusal(
            error.prior_use_unknown(), error.code.kind == error.kind, error.code == adapter_resolve::recorded_refusal(cause).code,
        ),
        None => false,
    };
    agrees.then_some(()).ok_or_else(|| invalid_record().with_prior_use_unknown())
}

/// Open the exact origin once. A second key, basis or timestamp cannot replace it.
pub(super) fn receipt_of(bytes: &[u8]) -> Result<Receipt> {
    let (origin, answer) = recorded::Origin::split(bytes).ok_or_else(|| family::invalid("Malformed receipt origin"))?;
    let receipt = answer::split(answer).ok_or_else(|| family::invalid("Malformed receipt answer"))?;
    let basis = Basis::new(origin.database, origin.position);
    let system_time = Timestamp(origin.time);
    let head = evidence_head(Cut { basis, system_time });
    let decoded = Receipt {
        key: rtdb_domain::retry_identity::RetryIdentity::decode_ledger_bytes(origin.key)
            .map_err(|_| crate::errors::invalid_record())?,
        basis,
        system_time,
        outcome: outcome_of(receipt.outcome)?,
        replayed: false,
        erasure: receipt.erasure.map(Timestamp),
        adapter: receipt.adapter.map(|evidence| evidence_of(evidence, head)).transpose()?,
        reservation_guard: None,
        decision: None,
    };
    check_adapter_receipt(&decoded)?;
    Ok(decoded)
}

const REFUSAL_CODES: &[(i32, rtdb_value::error::Code)] = &[
    (proto::RecordedRefusalCode::WindowExpired as i32, crate::errors::WINDOW_EXPIRED),
    (proto::RecordedRefusalCode::KeyExpired as i32, rtdb_domain::errors::KEY_EXPIRED),
    (proto::RecordedRefusalCode::KeyWindowTooLong as i32, rtdb_domain::errors::KEY_WINDOW_TOO_LONG),
    (proto::RecordedRefusalCode::InvalidWindow as i32, crate::errors::INVALID_WINDOW),
    (proto::RecordedRefusalCode::InvalidRequirement as i32, crate::errors::INVALID_REQUIREMENT),
    (proto::RecordedRefusalCode::RequirementFailed as i32, crate::errors::REQUIREMENT_FAILED),
    (proto::RecordedRefusalCode::WrittenBasis as i32, crate::errors::WRITTEN_BASIS),
    (proto::RecordedRefusalCode::FeatureRequired as i32, crate::errors::FEATURE_REQUIRED),
    (proto::RecordedRefusalCode::UnknownIndex as i32, crate::errors::UNKNOWN_INDEX),
    (proto::RecordedRefusalCode::UnknownTable as i32, crate::errors::UNKNOWN_TABLE),
    (proto::RecordedRefusalCode::AlreadyPresent as i32, crate::errors::ALREADY_PRESENT),
    (proto::RecordedRefusalCode::ConstraintExists as i32, crate::errors::CONSTRAINT_EXISTS),
    (proto::RecordedRefusalCode::EmptyValidTime as i32, crate::errors::EMPTY_VALID_TIME),
    (proto::RecordedRefusalCode::IndexExists as i32, crate::errors::INDEX_EXISTS),
    (proto::RecordedRefusalCode::IndexInUse as i32, crate::errors::INDEX_IN_USE),
    (proto::RecordedRefusalCode::IndexKey as i32, crate::errors::INDEX_KEY),
    (proto::RecordedRefusalCode::InvalidConstraint as i32, crate::errors::INVALID_CONSTRAINT),
    (proto::RecordedRefusalCode::InvalidIndex as i32, crate::errors::INVALID_INDEX),
    (proto::RecordedRefusalCode::InvalidTable as i32, crate::errors::INVALID_TABLE),
    (proto::RecordedRefusalCode::InvalidTtl as i32, crate::errors::INVALID_TTL),
    (proto::RecordedRefusalCode::InvalidValidTime as i32, crate::errors::INVALID_VALID_TIME),
    (proto::RecordedRefusalCode::LabelledTime as i32, crate::errors::LABELLED_TIME),
    (proto::RecordedRefusalCode::MixedWriteScopes as i32, crate::errors::MIXED_WRITE_SCOPES),
    (proto::RecordedRefusalCode::SchemaHistory as i32, crate::errors::SCHEMA_HISTORY),
    (proto::RecordedRefusalCode::SystemTable as i32, crate::errors::SYSTEM_TABLE),
    (proto::RecordedRefusalCode::VisibilityColumnRequired as i32, crate::errors::VISIBILITY_COLUMN_REQUIRED),
    (proto::RecordedRefusalCode::VisibilityDeclaration as i32, crate::errors::VISIBILITY_DECLARATION),
    (proto::RecordedRefusalCode::ScopeLabel as i32, crate::errors::SCOPE_LABEL),
    (proto::RecordedRefusalCode::WriteScope as i32, crate::errors::WRITE_SCOPE),
    (proto::RecordedRefusalCode::ClockRefused as i32, crate::errors::CLOCK_REFUSED),
    (proto::RecordedRefusalCode::PlacementImmutable as i32, rtdb_catalog::errors::PLACEMENT_IMMUTABLE),
    (proto::RecordedRefusalCode::PlacementLocality as i32, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY),
    (proto::RecordedRefusalCode::ReservedField as i32, rtdb_fold_persisted::errors::RESERVED_FIELD),
    (proto::RecordedRefusalCode::SchemaKey as i32, rtdb_fold_persisted::errors::SCHEMA_KEY),
    (proto::RecordedRefusalCode::SchemaKeyChange as i32, rtdb_fold_persisted::errors::SCHEMA_KEY_CHANGE),
    (proto::RecordedRefusalCode::SchemaType as i32, rtdb_fold_persisted::errors::SCHEMA_TYPE),
    (proto::RecordedRefusalCode::SchemaTypeChange as i32, rtdb_fold_persisted::errors::SCHEMA_TYPE_CHANGE),
    (proto::RecordedRefusalCode::UndeclaredColumn as i32, rtdb_fold_persisted::errors::UNDECLARED_COLUMN),
];

/// The generic kind and the payload-bearing erased unit are the only
/// declarations supplied by the details. Named declarations take priority,
/// even if their names coincide with the corresponding kind's own name.
fn refusal_code(error: &Anomaly, received: Option<i32>) -> Option<i32> {
    let fallback = outcome_step::fallback_code(
        error.erased_unit().is_some(), error.code.name == rtdb_value::error::ERASED_UNIT,
        error.is_caller_error(), error.code.name == error.code.public_name(),
        proto::RecordedRefusalCode::ErasedUnit as i32, proto::RecordedRefusalCode::Kind as i32,
    );
    refusal_label::canonical_tag(
        REFUSAL_CODES, &error.code, fallback, error.code.kind == error.kind, error.prior_use_unknown(), received,
    )
}

fn encode_refusal(error: &Anomaly) -> Result<(i32, Vec<u8>)> {
    let code = refusal_code(error, None)
        .ok_or_else(|| Anomaly::from_code(crate::errors::RECORD_ENCODING, "Only a definite recorded refusal may enter a receipt"))?;
    let details = serde_json::to_vec(error)
        .map_err(|error| Anomaly::from_code(crate::errors::RECORD_ENCODING, error.to_string()))?;
    Ok((code, details))
}

fn reserved_detail(error: &Anomaly) -> bool {
    wire_step::reserved_refusal(
        error.code.detail.is_some(), REFUSAL_CODES.iter().any(|(_, declared)| declared.detail == error.code.detail),
    )
}

fn decode_refusal(code: i32, details: &[u8]) -> Result<Anomaly> {
    let wire_code = proto::RecordedRefusalCode::try_from(code).map_err(|_| invalid_record())?;
    let mut error: Anomaly = serde_json::from_slice(details).map_err(|_| invalid_record())?;
    restore_refusal_label(&mut error, code, wire_code)?;
    refusal_code(&error, Some(code)).ok_or_else(invalid_record)?;
    Ok(error)
}

fn restore_refusal_label(error: &mut Anomaly, code: i32, wire_code: proto::RecordedRefusalCode) -> Result<()> {
    if let Some(declared) = refusal_label::lookup(REFUSAL_CODES, code) {
        if error.code.detail != declared.detail { return Err(invalid_record()); }
        error.code = declared.clone();
    } else if wire_code == proto::RecordedRefusalCode::ErasedUnit {
        error.code = rtdb_value::error::Code::new(rtdb_value::error::ERASED_UNIT, error.kind.clone());
    } else if reserved_detail(error) {
        return Err(invalid_record());
    }
    Ok(())
}

pub(super) fn record_plain_refusal(error: &Anomaly) -> Result<Outcome> {
    let (code, details) = encode_refusal(error)?;
    Ok(Outcome::Refused { error: decode_refusal(code, &details)? })
}

fn decision(outcome: &Outcome) -> Result<answer::Decision<Vec<u8>, failed_guards::Packed<'_>>> {
    outcome.as_ref().try_map(
        |failed| failed_guards::declare(failed).ok_or_else(|| {
            Anomaly::from_code(crate::errors::RECORD_ENCODING, "Otherwise requires encodable failed guards in strictly increasing order")
        }),
        encode_refusal,
    )
}

#[cfg(test)]
fn outcome(outcome: &Outcome) -> Result<proto::Outcome> {
    use proto::outcome::Kind;
    let kind = match outcome {
        Outcome::Then => Kind::Then(proto::Empty {}),
        Outcome::Otherwise { failed } => Kind::Otherwise(proto::outcome::Otherwise {
            failed: failed.iter().map(|&i| i as u64).collect(),
        }),
        Outcome::Refused { error } => {
            let (code, details) = encode_refusal(error)?;
            Kind::RecordedRefusal(proto::RecordedRefusal { code: Some(code), details: Some(details) })
        }
    };
    Ok(proto::Outcome { kind: Some(kind) })
}

fn outcome_of(outcome: answer::Decision<&[u8], Vec<usize>>) -> Result<Outcome> {
    outcome.try_map(Ok, |(code, details)| decode_refusal(code, details))
}

/// Recorded adapter evidence. A validation and an unrecorded refusal answer at the head and are never stored, and a
/// regressed history is never recorded: each is refused.
fn adapter_message(evidence: &Evidence) -> Result<answer::Adapter<proto::adapter_evidence::Applied, proto::AdapterRefusal>> {
    use answer::Adapter as Kind;
    let kind = match evidence {
        Evidence::Applied { batch_digest, adds, erasures, .. } => Kind::Applied(proto::adapter_evidence::Applied {
            batch_digest: Some(batch_digest.to_vec()),
            adds: adds.iter().map(add_result).collect(),
            erasures: erasures.iter().map(|id| id.to_vec()).collect(),
        }),
        Evidence::Refused(refusal) => Kind::Refused(adapter_refusal(refusal)?),
        Evidence::Validated { .. } | Evidence::Unrecorded(_) => {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "Only a recorded adapter outcome is stored"));
        }
    };
    Ok(kind)
}

#[cfg(test)]
fn evidence(evidence: &Evidence) -> Result<proto::AdapterEvidence> {
    use proto::adapter_evidence::Kind;
    let kind = match adapter_message(evidence)? {
        answer::Adapter::Applied(body) => Kind::Applied(body),
        answer::Adapter::Refused(body) => Kind::Refused(body),
    };
    Ok(proto::AdapterEvidence { kind: Some(kind) })
}

pub(super) fn evidence_head(Cut { basis, system_time }: Cut) -> Head {
    Head {
        cut: LogCut { log: LogId::of(basis.database), through: basis.version() },
        time: Some(system_time),
    }
}

fn evidence_of(evidence: answer::Adapter<&[u8]>, head: Head) -> Result<Evidence> {
    let bytes = match evidence {
        answer::Adapter::Applied(bytes) => bytes,
        answer::Adapter::Refused(bytes) => return Ok(Evidence::Refused(adapter_refusal_of(family::decode(bytes)?)?)),
    };
    let applied: proto::adapter_evidence::Applied = family::decode(bytes)?;
    Ok(Evidence::Applied {
        head,
        batch_digest: array(required(applied.batch_digest, "an applied batch's digest")?, "batch digest")?,
        adds: applied.adds.into_iter().map(add_result_of).collect::<Result<_>>()?,
        erasures: applied.erasures.into_iter().map(|id| array(id, "erasure id")).collect::<Result<_>>()?,
    })
}

fn iid(iid: &Iid) -> Option<Vec<u8>> { Some(iid.0.to_vec()) }

/// A kept count's event as the family carries it (SHARD-v2 R44): the fields the erase and the count do not give, and its digest.
fn kept_event(event: &rtdb_index::kept_total::KeptEvent) -> proto::effect::erase_versions::kept_count::Event {
    use proto::effect::erase_versions::kept_count::{Event, event::Deadline};
    Event {
        database: event.database.to_vec(), ended_at: Some(event.ended_at), owner: Some(event.owner), generation: event.generation,
        version_time: event.version.system_from, source_version: Some(event.version.version), version_ordinal: event.version.ordinal,
        deadline: event.deadline.map(|micros| Deadline { micros }), id: event.id().to_vec(),
    }
}

/// The event [`kept_event`] carried for the count of `projection` of the erase of `table`'s row `id` at `iid`: refused where
/// the digest it carries is not the digest of the event it names, so a tampered field never reaches a settle-once ledger.
fn kept_event_of(
    event: proto::effect::erase_versions::kept_count::Event, table: &rtdb_storage_encoding::id::TableRef, id: &rtdb_storage_encoding::id::EntityId,
    iid: Iid, projection: [u8; 32],
) -> Result<rtdb_index::kept_total::KeptEvent> {
    let rtdb_storage_encoding::id::EntityId::Binary(key) = id else {
        return Err(super::db_writer::kept_event_forged("A kept event names a row with no logical place"));
    };
    let (place, _) = rtdb_storage_encoding::row_key::split_key(key)
        .ok_or_else(|| super::db_writer::kept_event_forged("A kept event names a row with no logical place"))?;
    let decoded = rtdb_index::kept_total::KeptEvent {
        database: array(event.database, "kept event database")?, ended_at: required(event.ended_at, "the version that ended a kept event")?,
        owner: required(event.owner, "the owner of a kept event")?, table: table.clone(),
        generation: event.generation, projection, place,
        version: rtdb_index::projection::VersionId {
            iid: iid.0, system_from: event.version_time,
            version: required(event.source_version, "a kept event's source version")?, ordinal: event.version_ordinal,
        },
        deadline: event.deadline.map(|deadline| deadline.micros),
    };
    if event.id != decoded.id() {
        return Err(super::db_writer::kept_event_forged("A kept event's identity is not the digest of the event it names"));
    }
    Ok(decoded)
}

impl ResolvedTransact {
    /// Whether the decoder reads back each part of the record that it can refuse for a value its type admits. A put is
    /// refused only for cells that nest too deeply, five messages below the record: effect, put, cells, cell and value. A
    /// delete, an erase, a placement, a family erase and a census index have no such value: each of their fields is
    /// written as its type holds it, and the decoder takes every value of that type.
    pub(super) fn check_carried(&self) -> Result<()> {
        let room = family::nesting::Room::at(5).ok_or_else(invalid_record)?;
        let opens = self.effects.iter().all(|carried| opens_again(carried, room));
        if !opens { return Err(invalid_record()); }
        if let Outcome::Refused { error } = &self.receipt.outcome {
            let (code, details) = encode_refusal(error)?;
            decode_refusal(code, &details)?;
        }
        Ok(())
    }
}

fn opens_again(carried: &Effect, room: family::nesting::Room) -> bool {
    match carried {
        Effect::Put { cells, .. } => cells.values().all(|value| family::nests_within(value, room)),
        Effect::CountGroup { .. } | Effect::EraseVersions { .. }
        | Effect::FoldExpired { .. } => effect_of(effect(carried)).is_ok_and(|read| read == *carried),
        Effect::Delete { .. } | Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::Place { .. }
        | Effect::DeletePlaced { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::CensusIndex { .. } => true,
    }
}

/// `effect` as the family carries it.
pub(super) fn effect(effect: &Effect) -> proto::Effect {
    use proto::effect::{self as message, Kind};
    let kind = match effect {
        Effect::Put { table, valid, cells } => Kind::Put(message::Put {
            table: Some(table_ref(table)), valid: Some(interval(*valid)), cells: Some(fields(cells)),
        }),
        Effect::Delete { table, id, valid, units } => Kind::Delete(message::Delete {
            table: Some(table_ref(table)), id: Some(entity_id(id)), valid: Some(interval(*valid)), units: family::typed::set(units),
            units_count: Some(units.len() as u64),
        }),
        Effect::DeletePlaced { table, id, iid: placed, valid, units } => Kind::DeletePlaced(message::DeletePlaced {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(placed), valid: Some(interval(*valid)), units: family::typed::set(units),
            units_count: Some(units.len() as u64),
        }),
        effect => return proto::Effect { kind: summary_kind(effect) },
    };
    proto::Effect { kind: Some(kind) }
}

fn summary_kind(effect: &Effect) -> Option<proto::effect::Kind> {
    use proto::effect::{self as message, Kind};
    Some(match effect {
        Effect::Erase { table, id } => Kind::Erase(message::Erase { table: Some(table_ref(table)), id: Some(entity_id(id)) }),
        Effect::CountGroup { group, count } => Kind::CountGroup(count_group_message(group, count)),
        Effect::Place { table, placement: class } => Kind::Place(message::Place { table: Some(table_ref(table)), placement: Some(placement(class)) }),
        Effect::RowsOwed { subjects } => Kind::RowsOwed(message::RowsOwed { subjects: Some(*subjects) }),
        effect => return erase_kind(effect),
    })
}

/// An effect of an erase, or one that [`bound_kind`] writes.
fn erase_kind(effect: &Effect) -> Option<proto::effect::Kind> {
    use proto::effect::{self as message, Kind};
    Some(match effect {
        Effect::EraseIid { table, id, iid: erased } => Kind::EraseIid(message::EraseIid {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
        }),
        Effect::EraseVersions { table, id, iid: erased, versions, ends_visible, kept_counts } => Kind::EraseVersions(message::EraseVersions {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
            versions: versions.iter().map(|mark| proto::EraseMark { time: Some(mark.time.0), ordinal: Some(mark.ordinal), version: Some(mark.version) }).collect(),
            versions_count: Some(versions.len() as u64),
            ends_visible: Some(*ends_visible),
            kept_counts: kept_counts.iter().map(kept_count_message).collect(),
        }),
        Effect::FamilyErase { issuer, position, units, part, more } => Kind::FamilyErase(message::FamilyErase {
            issuer: Some(issuer.to_vec()), position: Some(*position), units: units.iter().map(|unit| unit.to_vec()).collect(),
            units_count: Some(units.len() as u64), part: Some(*part), more: Some(*more),
        }),
        effect => return bound_kind(effect),
    })
}

/// An effect on what binds units, folds and census rows. [`effect`] and [`erase_kind`] write every other one, so none of them
/// is asked for here.
fn bound_kind(effect: &Effect) -> Option<proto::effect::Kind> {
    use proto::effect::{self as message, Kind};
    Some(match effect {
        Effect::FoldExpired { table, place, projection, events } =>
            Kind::FoldedExpiry(family::typed::folded_expiry(table, place, projection, events)),
        Effect::CensusIndex { table, rows } => Kind::CensusIndex(message::CensusIndex {
            table: Some(table_ref(table)),
            rows: rows.iter().map(|(row, slices)| proto::CensusRow {
                iid: iid(row),
                slices: slices.iter().map(|(valid, bytes)| proto::CensusSlice { valid: Some(interval(*valid)), bytes: Some(*bytes) }).collect(),
            }).collect(),
        }),
        Effect::Put { .. } | Effect::Delete { .. } | Effect::Erase { .. } | Effect::CountGroup { .. } | Effect::Place { .. }
        | Effect::DeletePlaced { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. } | Effect::FamilyErase { .. }
        | Effect::RowsOwed { .. } => return None,
    })
}

fn count_group_message(
    group: &rtdb_fold_persisted::history::CountedGroup, count: &rtdb_fold_persisted::history::GroupCount,
) -> proto::effect::CountGroup {
    proto::effect::CountGroup {
        group: Some(proto::CountedGroup {
            table: Some(table_ref(&group.table)), constraint: Some(group.constraint.clone()), epoch: Some(group.epoch),
            group: Some(group.group.to_vec()),
        }),
        count: count.steps().iter().map(|(time, step)| proto::CountStep { time: Some(time.0), step: Some(*step) }).collect(),
    }
}

fn kept_count_message(count: &crate::record_effect::KeptCount) -> proto::effect::erase_versions::KeptCount {
    proto::effect::erase_versions::KeptCount {
        index: Some(count.index.clone()), projection: Some(count.projection.to_vec()),
        event: count.event.as_ref().map(kept_event),
        group: count.group.as_ref().map(family::typed::kept_group),
    }
}

/// The effect [`effect`] carried.
pub(super) fn effect_of(effect: proto::Effect) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match required(effect.kind, "an effect's kind")? {
        Kind::Put(put) => Effect::Put { table: table_of(put.table)?, valid: interval_of(put.valid)?, cells: fields_of(put.cells)? },
        Kind::Delete(delete) => Effect::Delete {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(family::listed(delete.units_count, delete.units, "a delete's units")?, "a delete's units")?,
        },
        Kind::DeletePlaced(delete) => Effect::DeletePlaced {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, iid: iid_of(delete.iid)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(family::listed(delete.units_count, delete.units, "a delete's units")?, "a delete's units")?,
        },
        kind => return summary_effect_of(kind),
    })
}

fn summary_effect_of(kind: proto::effect::Kind) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match kind {
        Kind::Erase(erase) => Effect::Erase { table: table_of(erase.table)?, id: entity_id_of(erase.id)? },
        Kind::CountGroup(count) => count_group_of(count)?,
        Kind::Place(place) => Effect::Place { table: table_of(place.table)?, placement: placement_of(place.placement)? },
        Kind::RowsOwed(owed) => Effect::RowsOwed { subjects: required(owed.subjects, "what an erase owes its ledger")? },
        kind => return erase_effect_of(kind),
    })
}

/// An effect of an erase, or one that [`bound_effect_of`] reads.
fn erase_effect_of(kind: proto::effect::Kind) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match kind {
        Kind::EraseIid(erase) => Effect::EraseIid { table: table_of(erase.table)?, id: entity_id_of(erase.id)?, iid: iid_of(erase.iid)? },
        Kind::EraseVersions(erase) => erase_versions_of(erase)?,
        Kind::FamilyErase(family) => Effect::FamilyErase {
            issuer: array(required(family.issuer, "a family erase's issuer")?, "family erase issuer")?,
            position: required(family.position, "a family erase's position")?,
            units: family::listed(family.units_count, family.units, "the units of a family erase")?.into_iter().map(|unit| array(unit, "family erase unit")).collect::<Result<_>>()?,
            part: required(family.part, "the part of a family erase")?,
            more: required(family.more, "whether a later record names the rest of a family erase")?,
        },
        kind => return bound_effect_of(kind),
    })
}

/// An effect on what binds units, folds and census rows. [`effect_of`] and [`erase_effect_of`] read every other kind.
fn bound_effect_of(kind: proto::effect::Kind) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match kind {
        Kind::FoldedExpiry(fold) => {
            let (table, place, projection, events) = family::typed::folded_expiry_of(fold)?;
            Effect::FoldExpired { table, place, projection, events }
        }
        Kind::CensusIndex(census) => census_index_of(census)?,
        Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_) | Kind::Put(_) | Kind::Delete(_) | Kind::Erase(_) | Kind::CountGroup(_)
        | Kind::Place(_) | Kind::DeletePlaced(_) | Kind::EraseIid(_) | Kind::EraseVersions(_) | Kind::FamilyErase(_) | Kind::RowsOwed(_) => return Err(rtdb_format_keys::log_record::extension_unsupported()),
    })
}

fn count_group_of(count: proto::effect::CountGroup) -> Result<Effect> {
    let group = required(count.group, "a counted group")?;
    Ok(Effect::CountGroup {
        group: rtdb_fold_persisted::history::CountedGroup {
            table: table_of(group.table)?,
            constraint: required(group.constraint, "a counted group's constraint")?,
            epoch: required(group.epoch, "a counted group's epoch")?,
            group: array(required(group.group, "a counted group's key")?, "counted group key")?,
        },
        count: rtdb_fold_persisted::history::GroupCount::from_steps(count.count.into_iter()
            .map(|step| Ok((timestamp_of(step.time, "a count step's time")?, required(step.step, "a count step")?)))
            .collect::<Result<_>>()?)
            .map_err(|error| family::invalid(error.message.unwrap_or_default()))?,
    })
}

fn erase_versions_of(erase: proto::effect::EraseVersions) -> Result<Effect> {
    let (table, id, iid) = (table_of(erase.table)?, entity_id_of(erase.id)?, iid_of(erase.iid)?);
    let kept_counts = erase.kept_counts.into_iter().map(|count| kept_count_of(count, &table, &id, iid)).collect::<Result<_>>()?;
    Ok(Effect::EraseVersions {
        table, id, iid,
        versions: family::listed(erase.versions_count, erase.versions, "an erase's versions")?.into_iter().map(|mark| Ok(rtdb_fold_core::erasure::EraseMark {
            time: timestamp_of(mark.time, "an erased version's time")?, version: required(mark.version, "an erased version's transaction")?, ordinal: required(mark.ordinal, "an erased version's ordinal")?,
        })).collect::<Result<_>>()?,
        ends_visible: required(erase.ends_visible, "whether an erase ends its row's visible version")?,
        kept_counts,
    })
}

fn kept_count_of(
    count: proto::effect::erase_versions::KeptCount, table: &rtdb_storage_encoding::id::TableRef, id: &rtdb_storage_encoding::id::EntityId, iid: Iid,
) -> Result<crate::record_effect::KeptCount> {
    let projection = array(required(count.projection, "a kept count's projection")?, "kept count projection")?;
    let event = count.event.map(|event| kept_event_of(event, table, id, iid, projection)).transpose()?;
    let group = count.group.map(|group| {
        let source = event.as_ref().ok_or_else(|| super::db_writer::kept_event_forged("A kept group needs its exact event"))?;
        family::typed::kept_group_of(group, &source.place)
    }).transpose()?;
    Ok(crate::record_effect::KeptCount { index: required(count.index, "a kept count's index name")?, projection, event, group })
}

fn census_index_of(census: proto::effect::CensusIndex) -> Result<Effect> {
    Ok(Effect::CensusIndex {
        table: table_of(census.table)?,
        rows: census.rows.into_iter().map(|row| Ok((
            iid_of(row.iid)?,
            row.slices.into_iter()
                .map(|slice| Ok((interval_of(slice.valid)?, required(slice.bytes, "a census slice's bytes")?)))
                .collect::<Result<_>>()?,
        ))).collect::<Result<_>>()?,
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod retired_wire;
