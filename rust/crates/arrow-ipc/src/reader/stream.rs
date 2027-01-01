// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::{ArrowError, SchemaRef};

use crate::convert::MessageBuffer;
use crate::reader::counts::{self, Frame};
use crate::reader::{RecordBatchDecoder, body_length, header_missing, invalid_metadata_length, read_dictionary_impl};
use crate::{Message, MessageHeader};

/// A low-level interface for reading [`RecordBatch`] data from a stream of bytes
///
/// See [StreamReader](crate::reader::StreamReader) for a higher-level interface
#[derive(Debug, Default)]
pub struct StreamDecoder {
    /// The schema of this decoder, if read
    schema: Option<SchemaRef>,
    /// Lookup table for dictionaries by ID
    dictionaries: BTreeMap<i64, ArrayRef>,
    /// The decoder state
    state: DecoderState,
    /// A scratch buffer when a read is split across multiple `Buffer`
    buf: MutableBuffer,
    /// Whether or not array data in input buffers are required to be aligned
    require_alignment: bool,
}

#[derive(Debug)]
enum DecoderState {
    /// Decoding the message header
    Header {
        /// Temporary buffer
        buf: [u8; 4],
        /// Number of bytes read into buf
        read: u8,
        /// If we have read a continuation token
        continuation: bool,
    },
    /// Decoding the message flatbuffer
    Message {
        /// The size of the message flatbuffer
        size: usize,
    },
    /// Decoding the message body
    Body {
        /// The message flatbuffer
        message: MessageBuffer,
    },
    /// Reached the end of the stream
    Finished,
}

impl Default for DecoderState {
    fn default() -> Self {
        Self::Header {
            buf: [0; 4],
            read: 0,
            continuation: false,
        }
    }
}

impl StreamDecoder {
    /// Create a new [`StreamDecoder`]
    pub fn new() -> Self {
        Self::default()
    }

    /// Specifies whether or not array data in input buffers is required to be properly aligned.
    ///
    /// If `require_alignment` is true, this decoder will return an error if any array data in the
    /// input `buf` is not properly aligned.
    /// Under the hood it will use [`arrow_data::ArrayDataBuilder::build`] to construct
    /// [`arrow_data::ArrayData`].
    ///
    /// If `require_alignment` is false (the default), this decoder will automatically allocate a
    /// new aligned buffer and copy over the data if any array data in the input `buf` is not
    /// properly aligned. (Properly aligned array data will remain zero-copy.)
    /// Under the hood it will use [`arrow_data::ArrayDataBuilder::align_buffers`] to construct
    /// [`arrow_data::ArrayData`].
    pub fn with_require_alignment(mut self, require_alignment: bool) -> Self {
        self.require_alignment = require_alignment;
        self
    }

    /// Return the schema if decoded, else None.
    pub fn schema(&self) -> Option<SchemaRef> {
        self.schema.as_ref().map(|schema| schema.clone())
    }

    /// Try to read the next [`RecordBatch`] from the provided [`Buffer`]
    ///
    /// [`Buffer::advance`] will be called on `buffer` for any consumed bytes.
    ///
    /// The push-based interface facilitates integration with sources that yield arbitrarily
    /// delimited bytes ranges, such as a chunked byte stream received from object storage
    ///
    /// ```
    /// # use arrow_array::RecordBatch;
    /// # use arrow_buffer::Buffer;
    /// # use rtdb_arrow_ipc::reader::StreamDecoder;
    /// # use arrow_schema::ArrowError;
    /// #
    /// fn print_stream<I>(src: impl Iterator<Item = Buffer>) -> Result<(), ArrowError> {
    ///     let mut decoder = StreamDecoder::new();
    ///     for mut x in src {
    ///         while !x.is_empty() {
    ///             if let Some(x) = decoder.decode(&mut x)? {
    ///                 println!("{x:?}");
    ///             }
    ///             if let Some(schema) = decoder.schema() {
    ///                 println!("Schema: {schema:?}");
    ///             }
    ///         }
    ///     }
    ///     decoder.finish().unwrap();
    ///     Ok(())
    /// }
    /// ```
    pub fn decode(&mut self, buffer: &mut Buffer) -> Result<Option<RecordBatch>, ArrowError> {
        while !buffer.is_empty() {
            if let Some(batch) = self.step(buffer)? { return Ok(Some(batch)); }
        }
        Ok(None)
    }

    /// Takes the next part of a message from `buffer`. The state stays as it is where the part is not whole yet, or is refused.
    fn step(&mut self, buffer: &mut Buffer) -> Result<Option<RecordBatch>, ArrowError> {
        if let DecoderState::Body { message } = &self.state {
            let message = message.clone();
            return self.take_body(&message.as_ref(), buffer);
        }
        if let Some(next) = self.next_state(buffer)? { self.state = next; }
        Ok(None)
    }

    /// The state behind a header or the metadata of a message, once `buffer` has given all of it.
    fn next_state(&mut self, buffer: &mut Buffer) -> Result<Option<DecoderState>, ArrowError> {
        match &mut self.state {
            DecoderState::Header { buf, read, continuation } => take_header(buf, read, *continuation, buffer),
            DecoderState::Message { size } => {
                let metadata = take_whole(&mut self.buf, buffer, *size);
                Ok(metadata.map(MessageBuffer::try_new).transpose()?.map(|message| DecoderState::Body { message }))
            }
            DecoderState::Body { .. } => Ok(None),
            DecoderState::Finished => Err(ArrowError::IpcError("Unexpected EOS".to_string())),
        }
    }

    /// Decodes `message` once all of its body is here.
    fn take_body(&mut self, message: &Message<'_>, buffer: &mut Buffer) -> Result<Option<RecordBatch>, ArrowError> {
        let Some(body) = take_whole(&mut self.buf, buffer, body_length(message)?) else { return Ok(None) };
        let batch = self.take_message(message, &body)?;
        self.state = DecoderState::default();
        Ok(batch)
    }

    fn take_message(&mut self, message: &Message<'_>, body: &Buffer) -> Result<Option<RecordBatch>, ArrowError> {
        match message.header_type() {
            MessageHeader::Schema => self.take_schema(message)?,
            MessageHeader::RecordBatch => return self.decode_batch(message, body).map(Some),
            MessageHeader::DictionaryBatch => self.take_dictionary(message, body)?,
            MessageHeader::NONE => {}
            t => return Err(ArrowError::IpcError(format!("Message type unsupported by StreamDecoder: {t:?}"))),
        }
        Ok(None)
    }

    fn take_schema(&mut self, message: &Message<'_>) -> Result<(), ArrowError> {
        if self.schema.is_some() {
            return Err(ArrowError::IpcError("Not expecting a schema when messages are read".to_string()));
        }
        let schema = message.header_as_schema().ok_or_else(header_missing)?;
        self.schema = Some(Arc::new(crate::convert::checked_schema(schema)?));
        Ok(())
    }

    fn decode_batch(&self, message: &Message<'_>, body: &Buffer) -> Result<RecordBatch, ArrowError> {
        let batch = message.header_as_record_batch().ok_or_else(header_missing)?;
        let schema = self.schema.clone().ok_or_else(schema_missing)?;
        let version = message.version();
        RecordBatchDecoder::try_new(body, batch, schema, &self.dictionaries, &version)?
            .with_require_alignment(self.require_alignment)
            .read_record_batch()
    }

    fn take_dictionary(&mut self, message: &Message<'_>, body: &Buffer) -> Result<(), ArrowError> {
        let dictionary = message.header_as_dictionary_batch().ok_or_else(header_missing)?;
        let schema = self.schema.as_deref().ok_or_else(schema_missing)?;
        let version = message.version();
        read_dictionary_impl(body, dictionary, schema, &mut self.dictionaries, &version, self.require_alignment)
    }

    /// Signal the end of stream
    ///
    /// Returns an error if any partial data remains in the stream
    pub fn finish(&mut self) -> Result<(), ArrowError> {
        match self.state {
            DecoderState::Finished
            | DecoderState::Header {
                read: 0,
                continuation: false,
                ..
            } => Ok(()),
            _ => Err(ArrowError::IpcError("Unexpected End of Stream".to_string())),
        }
    }
}

fn schema_missing() -> ArrowError {
    ArrowError::IpcError("Missing schema".to_string())
}

/// Reads the word before a message from `arriving` and gives the state behind it. `continued` says that a marker came before.
fn take_header(
    word: &mut [u8; 4],
    read: &mut u8,
    continued: bool,
    arriving: &mut Buffer,
) -> Result<Option<DecoderState>, ArrowError> {
    let Some(stated) = take_word(word, read, arriving) else { return Ok(None) };
    match counts::frame(stated, continued) {
        Frame::Continuation => Ok(Some(DecoderState::Header { buf: [0; 4], read: 0, continuation: true })),
        Frame::End => Ok(Some(DecoderState::Finished)),
        Frame::Metadata(size) => Ok(Some(DecoderState::Message { size })),
        Frame::Refused => Err(invalid_metadata_length(stated)),
    }
}

/// Moves what has arrived into `word`, which holds `read` bytes, and gives the word once it is whole.
fn take_word(word: &mut [u8; 4], read: &mut u8, arriving: &mut Buffer) -> Option<i32> {
    let held = usize::from(*read);
    let part = counts::part(held, arriving.len(), word.len());
    for (byte, arrived) in word.iter_mut().skip(held).zip(arriving.iter().take(part)) { *byte = *arrived; }
    *read += part as u8;
    arriving.advance(part);
    (*read == 4).then(|| i32::from_le_bytes(*word))
}

/// The next part of a message once all of its `whole` bytes are here. They are not copied where they arrive together; otherwise
/// `held` keeps those that came before.
fn take_whole(held: &mut MutableBuffer, arriving: &mut Buffer, whole: usize) -> Option<Buffer> {
    if held.is_empty() && arriving.len() >= whole {
        let part = arriving.slice_with_length(0, whole);
        arriving.advance(whole);
        return Some(part);
    }
    take_part(held, arriving, whole);
    (held.len() == whole).then(|| std::mem::take(held).into())
}

/// Moves what has arrived in `buffer` to `held`, up to the `whole` bytes of this part of the message.
fn take_part(held: &mut MutableBuffer, buffer: &mut Buffer, whole: usize) {
    let part = counts::part(held.len(), buffer.len(), whole);
    held.extend_from_slice(&buffer[..part]);
    buffer.advance(part);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::writer::{IpcWriteOptions, StreamWriter};
    use arrow_array::{
        DictionaryArray, Int32Array, Int64Array, RecordBatch, RunArray, types::Int32Type,
    };
    use arrow_schema::{DataType, Field, Schema};

    // Further tests in arrow-integration-testing/tests/ipc_reader.rs

    #[test]
    fn test_eos() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("int32", DataType::Int32, false),
            Field::new("int64", DataType::Int64, false),
        ]));

        let input = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])) as _,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as _,
            ],
        )
        .unwrap();

        let mut buf = Vec::with_capacity(1024);
        let mut s = StreamWriter::try_new(&mut buf, &schema).unwrap();
        s.write(&input).unwrap();
        s.finish().unwrap();
        drop(s);

        let buffer = Buffer::from_vec(buf);

        let mut b = buffer.slice_with_length(0, buffer.len() - 1);
        let mut decoder = StreamDecoder::new();
        let output = decoder.decode(&mut b).unwrap().unwrap();
        assert_eq!(output, input);
        assert_eq!(b.len(), 7); // 8 byte EOS truncated by 1 byte
        assert!(decoder.decode(&mut b).unwrap().is_none());

        let err = decoder.finish().unwrap_err().to_string();
        assert_eq!(err, "Ipc error: Unexpected End of Stream");
    }

    #[test]
    fn a_stream_cut_into_single_bytes_gives_the_same_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("int32", DataType::Int32, false)]));
        let input = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2, 3])) as _]).unwrap();
        let mut written = Vec::new();
        let mut writer = StreamWriter::try_new(&mut written, &schema).unwrap();
        writer.write(&input).unwrap();
        writer.finish().unwrap();
        drop(writer);

        let mut decoder = StreamDecoder::new();
        let output: Vec<_> = written
            .iter()
            .filter_map(|byte| decoder.decode(&mut Buffer::from(&[*byte][..])).unwrap())
            .collect();
        assert_eq!(output, [input]);
        decoder.finish().unwrap();
    }

    #[test]
    fn a_negative_metadata_length_is_refused() {
        for (words, stated) in [(vec![-1, -1], -1), (vec![-1, i32::MIN], i32::MIN), (vec![-2], -2)] {
            let bytes: Vec<u8> = words.into_iter().flat_map(i32::to_le_bytes).collect();
            let refused = StreamDecoder::new().decode(&mut Buffer::from(bytes)).unwrap_err().to_string();
            assert_eq!(refused, format!("Parser error: Invalid metadata length: {stated}"));
        }
    }

    #[test]
    fn test_schema() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("int32", DataType::Int32, false),
            Field::new("int64", DataType::Int64, false),
        ]));

        let mut buf = Vec::with_capacity(1024);
        let mut s = StreamWriter::try_new(&mut buf, &schema).unwrap();
        s.finish().unwrap();
        drop(s);

        let buffer = Buffer::from_vec(buf);

        let mut b = buffer.slice_with_length(0, buffer.len() - 1);
        let mut decoder = StreamDecoder::new();
        let output = decoder.decode(&mut b).unwrap();
        assert!(output.is_none());
        let decoded_schema = decoder.schema().unwrap();
        assert_eq!(schema, decoded_schema);

        let err = decoder.finish().unwrap_err().to_string();
        assert_eq!(err, "Ipc error: Unexpected End of Stream");
    }

    #[test]
    fn test_read_ree_dict_record_batches_from_buffer() {
        let schema = Schema::new(vec![Field::new(
            "test1",
            DataType::RunEndEncoded(
                Arc::new(Field::new("run_ends".to_string(), DataType::Int32, false)),
                #[allow(deprecated)]
                Arc::new(Field::new_dict(
                    "values".to_string(),
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                    0,
                    false,
                )),
            ),
            true,
        )]);
        let batch = RecordBatch::try_new(
            schema.clone().into(),
            vec![Arc::new(
                RunArray::try_new(
                    &Int32Array::from(vec![1, 2, 3]),
                    &vec![Some("a"), None, Some("a")]
                        .into_iter()
                        .collect::<DictionaryArray<Int32Type>>(),
                )
                .expect("Failed to create RunArray"),
            )],
        )
        .expect("Failed to create RecordBatch");

        let mut buffer = vec![];
        {
            let mut writer = StreamWriter::try_new_with_options(
                &mut buffer,
                &schema,
                IpcWriteOptions::default(),
            )
            .expect("Failed to create StreamWriter");
            writer.write(&batch).expect("Failed to write RecordBatch");
            writer.finish().expect("Failed to finish StreamWriter");
        }

        let mut decoder = StreamDecoder::new();
        let buf = &mut Buffer::from(buffer.as_slice());
        while let Some(batch) = decoder
            .decode(buf)
            .map_err(|e| {
                ArrowError::ExternalError(format!("Failed to decode record batch: {e}").into())
            })
            .expect("Failed to decode record batch")
        {
            assert_eq!(batch, batch);
        }

        decoder.finish().expect("Failed to finish decoder");
    }
}
