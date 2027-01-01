//! The one walk through the bytes of a message by its schema. It admits a message only if its table has every field that it
//! carries, because Prost drops the others. The same walk sums what Prost may allocate for the message, so that a codec can
//! charge the memory before it decodes.
//!
//! `rtdb_adapter_api::evidence::retired_wire` walks the messages of the adapter's protocols with rules of their own.
//! [`check`] is for a protocol of this crate that has none, such as the mark that a peer asks for.

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, fmt, sync::LazyLock};

use prost::{
    DecodeError, Message, Name,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorSet, field_descriptor_proto::{Label, Type},
};

use crate::{
    fields_rule::{self, FieldMemory, FieldRoute, FrameFault, RECURSION_LIMIT},
    told::table::{Outside, field_at},
};

use rtdb_value::error::{Code, IncorrectKind, Kind};

/// An answer carries a field that this build does not have. What it tells of may have happened.
pub const UNREAD_ANSWER: Code = Code::new("rtdb.adapter/unread-answer", Kind::Incorrect(IncorrectKind::Invalid));

pub use crate::fields_rule::{TEXT_BYTES, Walked};
pub use crate::told::table::adapter_extensions;

/// Judges the bytes of a whole message, after its fields were found in its table.
pub type Admit<E> = fn(&[u8]) -> Result<(), E>;

/// What a protocol says of its messages beside their schema. The name of a message starts with a dot.
pub struct Rules<'a, E> {
    /// Numbers of a message that carry evidence which this build cannot check.
    pub extensions: &'a dyn Fn(&str) -> &'static [u32],
    /// The most entries that a field of a message may have, by the names of both.
    pub most: &'a dyn Fn(&str, &str) -> Option<usize>,
    pub admit: &'a dyn Fn(&str) -> Option<Admit<E>>,
}

/// The messages of some descriptors.
pub struct Schemas<E> {
    /// Ordered by full name, with the same indices that child fields use.
    messages: Vec<MessageSchema<E>>,
}

pub struct MessageSchema<E> {
    /// The full name, as a refusal tells it.
    pub name: String,
    extensions: &'static [u32],
    /// The number of each field, in the order of `fields`.
    numbers: Vec<u32>,
    fields: Vec<FieldSchema>,
    admit: Option<Admit<E>>,
}

struct FieldSchema {
    /// The place of a message field's type in [`Schemas::messages`].
    child: Option<usize>,
    memory: FieldMemory,
    most: Option<usize>,
}

fn field_memory(field: &FieldDescriptorProto, size: usize, map: bool) -> FieldMemory {
    fields_rule::memory_of(
        fields_rule::field_kind_of(field.r#type() as i32, map),
        field.label() == Label::Repeated,
        size,
        size_of::<String>(),
        size_of::<bytes::Bytes>(),
    )
}

/// Why a message is not admitted.
#[derive(Clone, Debug, PartialEq)]
pub enum Fault<'a, E> {
    /// The table of `message` does not have the field, which would be lost.
    NoField { message: &'a str, number: u32 },
    /// The field carries evidence that this build cannot check.
    Extension,
    Malformed(DecodeError),
    TooDeep,
    TooLarge,
    Truncated,
    /// The rule of a message refused it.
    Refused(E),
    /// No descriptor has the message.
    NoSchema,
}

impl<E: fmt::Display> fmt::Display for Fault<'_, E> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoField { message, number } => write!(out, "Field {number} of {message} is not one that this build reads"),
            Self::Extension => out.write_str("Protobuf message carries evidence that this build cannot check"),
            Self::Malformed(error) => error.fmt(out),
            Self::TooDeep => out.write_str("Protobuf message nesting is too deep"),
            Self::TooLarge => out.write_str("Protobuf message is too large"),
            Self::Truncated => out.write_str("Protobuf message is truncated"),
            Self::Refused(error) => error.fmt(out),
            Self::NoSchema => out.write_str("No descriptor has the protobuf message"),
        }
    }
}

impl<E> Schemas<E> {
    /// The schemas of `descriptors`, each beside the sizes that the build wrote for its messages.
    pub fn of(descriptors: &[(&[u8], &[(&str, usize)])], rules: &Rules<'_, E>) -> Self {
        let mut messages = BTreeMap::new();
        for (descriptor, _) in descriptors {
            collect_descriptor(&mut messages, descriptor);
        }
        let sizes: BTreeMap<&str, usize> = descriptors.iter().flat_map(|(_, sizes)| sizes.iter()).copied().collect();
        let places: BTreeMap<&str, usize> = messages.keys().map(String::as_str).zip(0..).collect();
        let maps: BTreeSet<&str> = messages.iter()
            .filter(|(_, message)| message.options.as_ref().is_some_and(|options| options.map_entry()))
            .map(|(name, _)| name.as_str()).collect();
        let children = Children { places: &places, sizes: &sizes, maps: &maps };
        let messages = messages.iter().map(|(name, message)| MessageSchema::of(name, message, &children, rules)).collect();
        Self { messages }
    }

    pub fn schema<M: Name>(&self) -> Option<&MessageSchema<E>> {
        let name = M::full_name();
        let place = self.messages.binary_search_by(|message| message.name.cmp(&name)).ok()?;
        self.messages.get(place)
    }

    /// Walks through a message of `schema`. The rule of each message in it is asked only if `admits`.
    pub fn walk<'a>(&'a self, schema: &'a MessageSchema<E>, bytes: &[u8], admits: bool) -> Result<Walked, Fault<'a, E>> {
        self.check(bytes, schema, admits, RECURSION_LIMIT)
    }

    #[allow(clippy::indexing_slicing, reason = "field_at answers a place in the table, and a child is a place in the messages.")]
    fn check<'a>(&'a self, bytes: &[u8], schema: &'a MessageSchema<E>, admits: bool, depth: usize) -> Result<Walked, Fault<'a, E>> {
        let mut fields = bytes;
        let mut walked = Walked::default();
        let mut entries = EntryCounts::default();
        while !fields.is_empty() {
            let (tag, wire) = decode_key(&mut fields).map_err(Fault::Malformed)?;
            let field = match field_at(&schema.numbers, schema.extensions, tag) {
                Ok(place) => &schema.fields[place],
                Err(Outside::Extension) => return Err(Fault::Extension),
                Err(Outside::NoField) => return Err(Fault::NoField { message: &schema.name, number: tag }),
            };
            walked = charge_field(walked, &mut entries, tag, field);
            match fields_rule::field_route(wire == WireType::LengthDelimited, field.child, depth) {
                FieldRoute::Skip => skip_value(wire, tag, &mut fields, field.memory, &mut walked.memory)?,
                FieldRoute::TooDeep => return Err(Fault::TooDeep),
                FieldRoute::Descend { index, remaining } => {
                    let length = decode_varint(&mut fields).map_err(Fault::Malformed)?;
                    let (body, rest) = fields_rule::nested_frame(fields, length).map_err(|fault| match fault {
                        FrameFault::TooLarge => Fault::TooLarge,
                        FrameFault::Truncated => Fault::Truncated,
                    })?;
                    let inner = self.check(body, &self.messages[index], admits, remaining)?;
                    walked = fields_rule::merge_walks(walked, inner);
                    fields = rest;
                }
            }
        }
        admit_message(admits, schema.admit, bytes)?;
        Ok(walked)
    }
}

#[allow(clippy::expect_used, reason = "The build embeds the descriptor, so a bad one fails the first check of any build.")]
fn collect_descriptor(messages: &mut BTreeMap<String, DescriptorProto>, descriptor: &[u8]) {
    let files = FileDescriptorSet::decode(descriptor).expect("Prost emits each descriptor and its messages from the same schema").file;
    for file in files {
        let package = file.package();
        let package = if package.is_empty() { String::new() } else { format!(".{package}") };
        for message in file.message_type {
            collect(messages, &package, message);
        }
    }
}

/// The adapter limits a single field of a query. Keep its count on the stack, even for interleaved occurrences.
#[derive(Default)]
struct EntryCounts {
    first: Option<(u32, usize)>,
    others: BTreeMap<u32, usize>,
}

/// Charges one occurrence of `field` and counts it against the most entries that its rule permits.
fn charge_field(walked: Walked, entries: &mut EntryCounts, tag: u32, field: &FieldSchema) -> Walked {
    let too_many = record_limit(entries, tag, field.most);
    fields_rule::merge_walks(walked, Walked { memory: field.memory.each, too_many })
}

fn record_limit(entries: &mut EntryCounts, tag: u32, most: Option<usize>) -> bool {
    let Some(most) = most else { return false };
    let (first, count) = entries.first.get_or_insert((tag, 0));
    let count = if *first == tag { count } else { entries.others.entry(tag).or_default() };
    let (next, over) = fields_rule::count_step(*count, most);
    *count = next;
    over
}

fn skip_value<'a, E>(wire: WireType, tag: u32, fields: &mut &[u8], memory: FieldMemory, total: &mut usize) -> Result<(), Fault<'a, E>> {
    let before = fields.len();
    skip_field(wire, tag, fields, DecodeContext::default()).map_err(Fault::Malformed)?;
    *total = fields_rule::charge_skipped(*total, memory.per_byte, wire == WireType::LengthDelimited, before - fields.len());
    Ok(())
}

fn admit_message<'a, E>(admits: bool, admit: Option<Admit<E>>, bytes: &[u8]) -> Result<(), Fault<'a, E>> {
    if let Some((check, body)) = fields_rule::admission_input(admits, admit, bytes) {
        check(body).map_err(Fault::Refused)?;
    }
    Ok(())
}

/// Takes `message` and the messages declared in it, each under its full name.
fn collect(messages: &mut BTreeMap<String, DescriptorProto>, parent: &str, mut message: DescriptorProto) {
    let name = format!("{parent}.{}", message.name());
    for nested in std::mem::take(&mut message.nested_type) {
        collect(messages, &name, nested);
    }
    messages.insert(name, message);
}

/// What the schema of a message says of the messages in its fields, by their type names.
struct Children<'a> {
    places: &'a BTreeMap<&'a str, usize>,
    sizes: &'a BTreeMap<&'a str, usize>,
    maps: &'a BTreeSet<&'a str>,
}

impl<E> MessageSchema<E> {
    #[allow(clippy::expect_used, reason = "protoc declares the type of every message field in the embedded descriptors, and the build writes the size of each.")]
    fn of(name: &str, message: &DescriptorProto, children: &Children<'_>, rules: &Rules<'_, E>) -> Self {
        let (numbers, fields) = message.field.iter().map(|field| {
            let child = (field.r#type() == Type::Message)
                .then(|| *children.places.get(field.type_name()).expect("a message field has a declared type"));
            let size = child.map_or(0, |_| *children.sizes.get(field.type_name()).expect("a declared message has a size"));
            let memory = field_memory(field, size, children.maps.contains(field.type_name()));
            (field.number() as u32, FieldSchema { child, memory, most: (rules.most)(name, field.name()) })
        }).unzip();
        Self {
            name: name.trim_start_matches('.').to_owned(), extensions: (rules.extensions)(name), numbers, fields, admit: (rules.admit)(name),
        }
    }
}

pub(crate) static OWN: LazyLock<Schemas<Infallible>> = LazyLock::new(|| {
    Schemas::of(&[(crate::DESCRIPTOR, crate::MESSAGE_SIZES)], &Rules { extensions: &|_| &[], most: &|_, _| None, admit: &|_| None })
});

/// Refuses a message of this crate with a field that its table, or that of a message in it, does not have.
pub fn check<M: Name>(bytes: &[u8]) -> Result<(), Fault<'static, Infallible>> {
    checked_memory::<M>(bytes).map(drop)
}

/// The decoded allocation bound from the same strict field walk.
pub fn checked_memory<M: Name>(bytes: &[u8]) -> Result<usize, Fault<'static, Infallible>> {
    OWN.walk(OWN.schema::<M>().ok_or(Fault::NoSchema)?, bytes, false).map(|walk| walk.memory)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{error::v1::Error, idle_owner::v1::{MarkReply, MarkRequest}};

    #[test]
    fn full_names_and_child_indices_use_the_same_sorted_table() {
        assert!(OWN.messages.windows(2).all(|pair| pair[0].name < pair[1].name));
        let reply = OWN.schema::<MarkReply>().unwrap();
        let error = OWN.schema::<Error>().unwrap();
        assert_eq!(reply.name, MarkReply::full_name());
        assert_eq!(error.name, Error::full_name());
        let field = field_at(&reply.numbers, reply.extensions, 15).unwrap();
        let child = reply.fields[field].child.unwrap();
        assert!(std::ptr::eq(error, &OWN.messages[child]));
        let empty = Schemas::<Infallible> { messages: Vec::new() };
        assert!(empty.schema::<MarkReply>().is_none());
    }

    #[test]
    fn an_empty_message_adds_no_charge_or_limit_violation() {
        let schema = OWN.schema::<MarkRequest>().unwrap();
        let empty = OWN.walk(schema, &[], false).unwrap();
        assert_eq!(empty, Walked { memory: 0, too_many: false });
        let prior = Walked { memory: 7, too_many: true };
        assert_eq!(fields_rule::merge_walks(prior, empty), prior);
        assert_eq!(fields_rule::merge_walks(empty, prior), prior);
        let field = FieldMemory::default();
        assert_eq!(fields_rule::charge_each(prior.memory, field.each), prior.memory);
        assert_eq!(fields_rule::charge_bytes(prior.memory, field.per_byte, usize::MAX), prior.memory);
    }

    #[test]
    fn a_later_sibling_cannot_clear_a_limit_or_wrap_memory() {
        let mut entries = EntryCounts::default();
        assert!(!record_limit(&mut entries, 1, Some(1)));
        let first = Walked { memory: usize::MAX - 1, too_many: record_limit(&mut entries, 1, Some(1)) };
        let second = Walked { memory: 2, too_many: record_limit(&mut entries, 2, None) };
        let combined = Walked { memory: usize::MAX, too_many: true };
        assert_eq!(fields_rule::merge_walks(first, second), combined);
        assert_eq!(fields_rule::merge_walks(second, first), combined);
        assert_eq!(fields_rule::charge_skipped(5, 3, true, 4), 17);
        assert_eq!(fields_rule::charge_skipped(5, 3, false, 4), 5);
        assert_eq!(entries.first, Some((1, 2)));
        assert!(entries.others.is_empty());
        assert!(record_limit(&mut entries, 2, Some(0)));
        assert_eq!(fields_rule::count_step(usize::MAX - 1, usize::MAX), (usize::MAX, false));
        assert_eq!(fields_rule::count_step(usize::MAX, usize::MAX), (usize::MAX, false));
        assert_eq!(fields_rule::count_step(usize::MAX, usize::MAX - 1), (usize::MAX, true));
    }

    #[test]
    fn interleaved_limited_fields_keep_independent_counts_per_message() {
        let schemas = Schemas::<Infallible>::of(&[(crate::DESCRIPTOR, crate::MESSAGE_SIZES)], &Rules {
            extensions: &|_| &[],
            most: &|_, name| match name {
                "w" => Some(2),
                "time_micros" => Some(1),
                _ => None,
            },
            admit: &|_| None,
        });
        let schema = schemas.schema::<MarkReply>().unwrap();
        let mut frame = MarkReply { w: 1, time_micros: None, error: None }.encode_to_vec();
        let time = MarkReply { w: 0, time_micros: Some(5), error: None }.encode_to_vec();
        let w = frame.clone();
        frame.extend_from_slice(&time);
        frame.extend_from_slice(&w);
        assert!(!schemas.walk(schema, &frame, true).unwrap().too_many);
        assert!(schemas.walk(schema, &[frame.as_slice(), &w].concat(), true).unwrap().too_many);
        assert!(schemas.walk(schema, &[frame.as_slice(), &time].concat(), true).unwrap().too_many);
        assert!(!schemas.walk(schema, &frame, true).unwrap().too_many);
    }

    #[test]
    fn only_a_nested_message_needs_depth() {
        use fields_rule::field_route;
        assert_eq!(field_route(false, Some(7), 0), FieldRoute::Skip);
        assert_eq!(field_route(true, None, 0), FieldRoute::Skip);
        assert_eq!(field_route(true, Some(7), 0), FieldRoute::TooDeep);
        assert_eq!(field_route(true, Some(7), 1), FieldRoute::Descend { index: 7, remaining: 0 });
    }

    #[test]
    fn nested_frame_returns_only_the_declared_prefix() {
        let bytes = [0x08, 0x01, 0x10, 0x02];
        for width in 0..=bytes.len() {
            assert_eq!(fields_rule::nested_frame(&bytes, width as u64), Ok(bytes.split_at(width)));
        }
        assert_eq!(fields_rule::nested_frame(&bytes, 5), Err(FrameFault::Truncated));
        assert_eq!(fields_rule::nested_frame(&bytes, usize::MAX as u64), Err(FrameFault::Truncated));
        for width in [1u64 << 32, u64::MAX] {
            let fault = if usize::try_from(width).is_err() { FrameFault::TooLarge } else { FrameFault::Truncated };
            assert_eq!(fields_rule::nested_frame(&bytes, width), Err(fault));
        }
    }

    #[test]
    fn second_frame_spends_only_the_remaining_bytes() {
        let input = [7, 9, 11];
        for split in 0..=input.len() {
            let (left, tail) = fields_rule::nested_frame(&input, split as u64).unwrap();
            let width = tail.len() as u64;
            assert_eq!(fields_rule::nested_frame(tail, width + 1), Err(FrameFault::Truncated));
            let (right, end) = fields_rule::nested_frame(tail, width).unwrap();
            assert!(end.is_empty());
            assert_eq!([left, right].concat(), input);
        }
    }

    #[test]
    fn only_a_checking_walk_delivers_the_exact_child_to_its_rule() {
        let check: Admit<u8> = |bytes| if bytes == [0x08, 0x01] { Err(1) } else { Err(2) };
        let bytes = [0x08, 0x01, 0x10, 0x02];
        let (body, rest) = fields_rule::nested_frame(&bytes, 2).unwrap();
        assert_eq!(admit_message(false, Some(check), body), Ok(()));
        assert_eq!(admit_message::<u8>(true, None, body), Ok(()));
        assert_eq!(admit_message(true, Some(check), body), Err(Fault::Refused(1)));
        assert_eq!(rest, [0x10, 0x02]);
    }

    #[test]
    fn a_mark_with_a_field_that_the_build_does_not_have_is_refused_wherever_it_stands() {
        let request = MarkRequest { through: 7 }.encode_to_vec();
        assert_eq!(check::<MarkRequest>(&request), Ok(()));
        let with = |mut bytes: Vec<u8>, number| { prost::encoding::bytes::encode(number, &vec![1], &mut bytes); bytes };
        let refused = |message, number| Err(Fault::NoField { message, number });
        assert_eq!(check::<MarkRequest>(&with(request, 2)), refused("rtdb.peer.v1.MarkRequest", 2));
        let error = with(Error::default().encode_to_vec(), 4000);
        let mut reply = MarkReply { w: 7, time_micros: Some(3), error: None }.encode_to_vec();
        assert_eq!(check::<MarkReply>(&reply), Ok(()));
        prost::encoding::bytes::encode(15, &error, &mut reply);
        assert_eq!(check::<MarkReply>(&reply), refused("rtdb.error.v1.Error", 4000));
    }
}
