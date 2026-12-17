use super::{
    BufferByteSource, MAX_METADATA_SIZE, Marker, ParseError, expect, string_prefix,
    value_payload_len, varint_prefix, version_prefix,
};

/// Offsets are relative to the pending record, including when payload bytes
/// have not arrived yet.
pub(crate) enum FrameState {
    Start,
    DictionaryAdd { next: usize },
    AwaitEnd { frame_len: usize },
}

impl FrameState {
    pub(crate) fn scan(
        &mut self,
        bytes: &[u8],
        limit: usize,
        offset: usize,
        #[cfg(test)] entry_headers: &mut usize,
    ) -> Result<Option<usize>, ParseError> {
        let exceeds = || {
            ParseError::new(format!(
                "pending record exceeds {limit} bytes at offset {offset}"
            ))
        };
        let boundary = |start: usize, len: usize| {
            let end = start
                .checked_add(len)
                .filter(|&n| n <= limit)
                .ok_or_else(exceeds)?;
            offset
                .checked_add(end)
                .ok_or_else(|| ParseError::new("stream position overflow"))?;
            Ok::<_, ParseError>(end)
        };

        loop {
            match *self {
                Self::Start => {
                    let Some(&tag) = bytes.first() else {
                        return Ok(None);
                    };
                    let min_len = match tag {
                        b'H' | b'A' => 7,
                        b'C' => 4,
                        b'V' => 8,
                        _ => {
                            return Err(ParseError::new(format!(
                                "Unexpected character at start of record: 0x{tag:02x}"
                            )));
                        }
                    };
                    boundary(0, min_len)?;

                    if tag == b'A' {
                        if bytes.len() < 5 {
                            return Ok(None);
                        }
                        *self = Self::DictionaryAdd { next: 5 };
                        continue;
                    }

                    let Some(end) = payload_end(bytes, tag, boundary)? else {
                        boundary(bytes.len(), 3)?;
                        return Ok(None);
                    };
                    *self = Self::AwaitEnd {
                        frame_len: boundary(end, 2)?,
                    };
                }
                Self::DictionaryAdd { next } => {
                    let Some(&tag) = bytes.get(next) else {
                        return Ok(None);
                    };
                    if tag == Marker::RecordEnd as u8 {
                        *self = Self::AwaitEnd {
                            frame_len: boundary(next, 2)?,
                        };
                        continue;
                    }

                    let mut source = BufferByteSource::with_offset(&bytes[next..], next);
                    source.next_byte();
                    let Some(len) = string_prefix(&mut source, tag)? else {
                        boundary(bytes.len(), 3)?;
                        return Ok(None);
                    };

                    #[cfg(test)]
                    {
                        *entry_headers += 1;
                    }
                    let next = boundary(source.pos(), len)?;
                    boundary(next, 2)?;
                    *self = Self::DictionaryAdd { next };
                }
                Self::AwaitEnd { frame_len } => {
                    let Some(tail) = bytes.get(frame_len - 2..) else {
                        return Ok(None);
                    };
                    let mut source = BufferByteSource::new(tail);
                    for expected in [Marker::RecordEnd as u8, b'\n'] {
                        if source.peek().is_none() {
                            return Ok(None);
                        }
                        expect(&mut source, expected)?;
                    }
                    return Ok(Some(frame_len));
                }
            }
        }
    }
}

/// Locate the terminator without materializing metadata or parsing a value.
fn payload_end(
    bytes: &[u8],
    tag: u8,
    boundary: impl Fn(usize, usize) -> Result<usize, ParseError>,
) -> Result<Option<usize>, ParseError> {
    let mut source = BufferByteSource::new(bytes);
    source.next_byte();

    let len = if tag == b'V' {
        if bytes.len() < 5 {
            return Ok(None);
        }
        source.skip(4)?;
        let Some(len) = varint_prefix(&mut source)? else {
            return Ok(None);
        };
        value_payload_len(len as usize)?
    } else {
        if tag == b'H' {
            for expected in *b"AU" {
                if source.peek().is_none() {
                    return Ok(None);
                }
                expect(&mut source, expected)?;
            }
        }

        let Some(version) = source.next_byte() else {
            return Ok(None);
        };
        if version_prefix(&mut source, version)?.is_none() {
            // A split header version still needs a metadata tag.
            if tag == b'H' {
                boundary(bytes.len(), 4)?;
            }
            return Ok(None);
        }
        if tag == b'C' {
            return Ok(Some(source.pos()));
        }

        let Some(marker) = source.next_byte() else {
            return Ok(None);
        };
        let Some(len) = string_prefix(&mut source, marker)? else {
            return Ok(None);
        };
        if len > MAX_METADATA_SIZE {
            return Err(ParseError::new("String too long"));
        }
        len
    };

    boundary(source.pos(), len).map(Some)
}
