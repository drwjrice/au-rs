//! Incremental AU decoding with bounded input buffering.
//!
//! Feed bytes, then call [`StreamDecoder::next_record`] until it returns
//! [`DecodeStatus::NeedMore`]. Only complete records reach the real handler;
//! callbacks are never replayed after a partial refill. Complete but malformed
//! values can emit callbacks before failing, as with `parse_record`; an error
//! latches the decoder to prevent retrying those callbacks.
//!
//! Input storage is reused and bounded by the configured maximum pending record size,
//! independently of dictionary-clear intervals. Dictionary strings are owned and
//! can grow independently. A whole record must fit; this is not fragment-level
//! value parsing. Partial dictionary-add records are probed again after refills.

use std::io::{self, Read};

use crate::byte_source::BufferByteSource;
use crate::decoder::parse_record;
use crate::dictionary::Dictionary;
use crate::error::ParseError;
use crate::handler::{RecordHandler, ValueHandler};
use crate::record_handler::AuRecordHandler;

#[cfg(feature = "tokio")]
pub mod tokio;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    Header,
    DictionaryClear,
    DictionaryAdd,
    Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum DecodeStatus {
    Record(RecordKind),
    NeedMore,
}

struct Probe;
impl RecordHandler for Probe {}

pub struct StreamDecoder {
    // Length tracks initialized storage; only input[cursor..end] is pending.
    input: Vec<u8>,
    cursor: usize,
    end: usize,
    offset: usize,
    max_pending: usize,
    peak_capacity: usize,
    dictionary: Dictionary,
    scratch: Vec<u8>,
    failure: Option<ParseError>,
}

/// A writable refill reservation from [`StreamDecoder::prepare_read`].
///
/// Only [`commit`](Self::commit) appends input. Dropping this reservation without
/// committing discards all writes, preserving previously buffered partial records.
/// Keep it local to a single read/poll; do not retain it across `Pending`.
#[must_use = "write and commit successful bytes, or drop to discard the refill"]
pub struct RefillBuffer<'a> {
    allowance: &'a mut [u8],
    end: &'a mut usize,
}

impl RefillBuffer<'_> {
    /// Initialized writable bytes with unspecified contents, possibly previous
    /// input or abandoned writes. Overwrite every byte you commit.
    pub fn buffer(&mut self) -> &mut [u8] {
        self.allowance
    }

    /// Append the first `n` bytes written by a successful read.
    ///
    /// Consumes the reservation and discards the unused suffix. A count larger
    /// than the allowance returns `InvalidInput` and discards the entire refill.
    /// Zero commits nothing; it does not mark final EOF or reset the dictionary.
    pub fn commit(self, n: usize) -> io::Result<()> {
        if n > self.allowance.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read count exceeds refill allowance",
            ));
        }
        *self.end += n;
        Ok(())
    }
}

impl StreamDecoder {
    /// `max_pending` limits input bytes, not dictionary or decoded-value memory.
    /// It must be positive. Refill chunk sizes are chosen separately by callers.
    pub fn new(max_pending: usize) -> Result<Self, ParseError> {
        if max_pending == 0 {
            return Err(ParseError::new(
                "maximum pending record size must be positive",
            ));
        }
        Ok(Self {
            input: Vec::new(),
            cursor: 0,
            end: 0,
            offset: 0,
            max_pending,
            peak_capacity: 0,
            dictionary: Dictionary::new(),
            scratch: Vec::new(),
            failure: None,
        })
    }

    #[must_use]
    pub const fn position(&self) -> usize {
        self.offset + self.cursor
    }

    #[must_use]
    pub const fn pending(&self) -> usize {
        self.end - self.cursor
    }

    /// High-water input allocation; excludes dictionary and handler storage.
    #[must_use]
    pub const fn peak_capacity(&self) -> usize {
        self.peak_capacity
    }

    fn compact(&mut self) {
        if self.cursor != 0 {
            self.input.copy_within(self.cursor..self.end, 0);
            self.end -= self.cursor;
            self.offset += self.cursor;
            self.cursor = 0;
        }
    }

    fn reserve(&mut self, needed: usize) {
        if needed > self.input.capacity() {
            let target = needed
                .max(self.input.capacity().saturating_mul(2))
                .min(self.max_pending);
            self.input.reserve_exact(target - self.input.len());
            self.peak_capacity = self.peak_capacity.max(self.input.capacity());
        }
    }

    /// Append as many bytes as fit, returning the number accepted. Drain records
    /// before retrying any unaccepted suffix. Does not invoke callbacks.
    pub fn feed(&mut self, bytes: &[u8]) -> Result<usize, ParseError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        self.compact();
        let n = bytes.len().min(self.max_pending - self.end);
        let end = self.end + n;
        self.offset
            .checked_add(end)
            .ok_or_else(|| ParseError::new("stream position overflow"))?;
        self.reserve(end);
        let reused = n.min(self.input.len() - self.end);
        self.input[self.end..self.end + reused].copy_from_slice(&bytes[..reused]);
        self.input.extend_from_slice(&bytes[reused..n]);
        self.end = end;
        Ok(n)
    }

    /// Read at most `chunk_size` bytes directly into reusable input storage.
    /// A zero read is temporary EOF; the caller decides when to call `finish`.
    /// Drain records before refilling. A full buffer must be processed first.
    pub fn read_from(&mut self, reader: &mut impl Read, chunk_size: usize) -> io::Result<usize> {
        let mut refill = self.prepare_read(chunk_size)?;
        let n = reader.read(refill.buffer())?;
        refill.commit(n)?;
        Ok(n)
    }

    /// Reserve up to `chunk_size` initialized bytes for a direct read.
    /// Contents are unspecified and may include previous input or abandoned
    /// writes. Overwrite every byte you commit.
    ///
    /// Drain [`next_record`](Self::next_record) to [`DecodeStatus::NeedMore`]
    /// before refilling. Consumed bytes are compacted without changing absolute
    /// stream/callback positions; partial bytes and the dictionary are retained.
    /// The allowance is capped by the remaining input limit. Zero chunk size or
    /// a full buffer returns `InvalidInput`; latched parse errors are returned too.
    ///
    /// Commit only the count from a successful read. Drop the reservation on
    /// error or `Pending`, even if the source wrote into the slice. A zero
    /// read is temporary EOF: the caller decides when to call [`finish`](Self::finish).
    /// The source/runtime must register a real wakeup before returning `Pending`;
    /// the decoder provides neither readiness notifications nor follow polling.
    ///
    /// A custom runtime adapter needs only this API and `next_record`:
    ///
    /// ```
    /// use au::{handler::ValueHandler, streaming::{DecodeStatus, StreamDecoder}};
    /// use std::{io, task::{Context, Poll}};
    ///
    /// // Replace with your runtime's reader trait; no framework is required.
    /// trait PollRead {
    ///     fn poll_read(&mut self, cx: &mut Context<'_>, buf: &mut [u8])
    ///         -> Poll<io::Result<usize>>;
    /// }
    ///
    /// fn poll_next_record(
    ///     decoder: &mut StreamDecoder, source: &mut impl PollRead,
    ///     cx: &mut Context<'_>, handler: &mut impl ValueHandler,
    /// ) -> Poll<io::Result<DecodeStatus>> {
    ///     loop {
    ///         match decoder.next_record(handler).map_err(io::Error::other)? {
    ///             record @ DecodeStatus::Record(_) => return Poll::Ready(Ok(record)),
    ///             DecodeStatus::NeedMore => {}
    ///         }
    ///         let mut refill = decoder.prepare_read(8192)?;
    ///         let n = match source.poll_read(cx, refill.buffer()) {
    ///             Poll::Pending => return Poll::Pending, // reservation drops
    ///             Poll::Ready(result) => result?,        // drops on error too
    ///         };
    ///         refill.commit(n)?;
    ///         if n == 0 { return Poll::Ready(Ok(DecodeStatus::NeedMore)); }
    ///     }
    /// }
    /// ```
    pub fn prepare_read(&mut self, chunk_size: usize) -> io::Result<RefillBuffer<'_>> {
        if let Some(error) = &self.failure {
            return Err(io::Error::other(error.clone()));
        }
        self.compact();
        let n = chunk_size.min(self.max_pending - self.end);
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "zero refill allowance",
            ));
        }
        let limit = self.end + n;
        self.offset
            .checked_add(limit)
            .ok_or_else(|| io::Error::other("stream position overflow"))?;
        if limit > self.input.len() {
            self.reserve(limit);
            self.input.resize(limit, 0);
        }
        Ok(RefillBuffer {
            allowance: &mut self.input[self.end..limit],
            end: &mut self.end,
        })
    }

    /// Decode at most one framed record. Every callback position is absolute in
    /// the decompressed stream, including after compaction or concatenated H/C.
    pub fn next_record(
        &mut self,
        handler: &mut impl ValueHandler,
    ) -> Result<DecodeStatus, ParseError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        let result = self.decode_record(handler);
        if let Err(error) = &result {
            self.failure = Some(error.clone());
        }
        result
    }

    fn decode_record(
        &mut self,
        handler: &mut impl ValueHandler,
    ) -> Result<DecodeStatus, ParseError> {
        let bytes = &self.input[self.cursor..self.end];
        let Some(&tag) = bytes.first() else {
            return Ok(DecodeStatus::NeedMore);
        };
        let mut probe = BufferByteSource::with_offset(bytes, self.position());
        match parse_record(&mut probe, &mut Probe) {
            Ok(_) => {}
            Err(error) if error.is_incomplete() => {
                if bytes.len() == self.max_pending {
                    return Err(ParseError::new(format!(
                        "pending record exceeds {} bytes at offset {}",
                        self.max_pending,
                        self.position()
                    )));
                }
                return Ok(DecodeStatus::NeedMore);
            }
            Err(error) => return Err(error),
        }
        let mut source = BufferByteSource::with_offset(&bytes[..probe.consumed()], self.position());
        let mut record_handler = AuRecordHandler::with_scratch(
            &mut self.dictionary,
            handler,
            std::mem::take(&mut self.scratch),
        );
        let result = parse_record(&mut source, &mut record_handler);
        self.scratch = record_handler.into_scratch();
        // A short read inside a complete record cannot be repaired by appending.
        result.map_err(|error| ParseError::new(error.to_string()))?;
        self.cursor += source.consumed();
        let kind = match tag {
            b'H' => RecordKind::Header,
            b'C' => RecordKind::DictionaryClear,
            b'A' => RecordKind::DictionaryAdd,
            _ => RecordKind::Value,
        };
        Ok(DecodeStatus::Record(kind))
    }

    /// Validate final EOF after draining records to `NeedMore`. Does not latch
    /// EOF: a live caller may append more data even after this check fails.
    pub fn finish(&self) -> Result<(), ParseError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if self.pending() != 0 {
            return Err(ParseError::incomplete(format!(
                "{} trailing bytes after the last complete record at offset {}",
                self.pending(),
                self.position()
            )));
        }
        Ok(())
    }
}

#[test]
fn reservations_reuse_initialized_storage_without_clearing() {
    let mut decoder = StreamDecoder::new(16).unwrap();
    decoder.prepare_read(8).unwrap().buffer().fill(0xab);

    for size in [4, 8, 12, 8] {
        decoder.prepare_read(size).unwrap().commit(0).unwrap();
        assert_eq!(&decoder.input[..8], &[0xab; 8]);
    }

    assert_eq!(decoder.input.len(), 12);
    decoder.finish().unwrap();
}
