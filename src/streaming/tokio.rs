//! Optional native Tokio adapter; no runtime required by the library.

use super::{DecodeStatus, StreamDecoder};
use crate::{error::ParseError, handler::ValueHandler};
use ::tokio::io::{AsyncRead, ReadBuf};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};

pub struct AsyncReader<R> {
    reader: R,
    decoder: StreamDecoder,
    chunk_size: usize,
}

impl<R: AsyncRead + Unpin> AsyncReader<R> {
    pub fn new(reader: R, chunk_size: usize, max_pending: usize) -> Result<Self, ParseError> {
        if chunk_size == 0 {
            return Err(ParseError::new("refill chunk size must be positive"));
        }
        Ok(Self {
            reader,
            decoder: StreamDecoder::new(max_pending)?,
            chunk_size,
        })
    }

    /// Returns one record or `NeedMore` on temporary EOF. `Pending` comes only
    /// from the underlying reader. Follow-mode polling remains caller-owned.
    pub fn poll_next_record(
        &mut self,
        cx: &mut Context<'_>,
        handler: &mut impl ValueHandler,
    ) -> Poll<io::Result<DecodeStatus>> {
        loop {
            match self
                .decoder
                .next_record(handler)
                .map_err(io::Error::other)?
            {
                status @ DecodeStatus::Record(_) => return Poll::Ready(Ok(status)),
                DecodeStatus::NeedMore => {}
            }
            let mut refill = self.decoder.prepare_read(self.chunk_size)?;
            let mut buf = ReadBuf::new(refill.buffer());
            let result = Pin::new(&mut self.reader).poll_read(cx, &mut buf);
            let n = match &result {
                Poll::Ready(Ok(())) => buf.filled().len(),
                _ => 0,
            };
            refill.commit(n)?;
            match result {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) if n == 0 => return Poll::Ready(Ok(DecodeStatus::NeedMore)),
                Poll::Ready(Ok(())) => {}
            }
        }
    }

    /// Dropping this future while pending retains partial input in the reader.
    pub async fn next_record(
        &mut self,
        handler: &mut impl ValueHandler,
    ) -> io::Result<DecodeStatus> {
        std::future::poll_fn(|cx| self.poll_next_record(cx, handler)).await
    }

    pub fn finish(&self) -> Result<(), ParseError> {
        self.decoder.finish()
    }

    #[must_use]
    pub const fn decoder(&self) -> &StreamDecoder {
        &self.decoder
    }

    #[must_use]
    pub fn into_inner(self) -> R {
        self.reader
    }
}
