use super::{
    BufferByteSource, Marker, ParseError, SMALL_INT_NEGATIVE, SMALL_INT_POSITIVE,
    inline_string_len, read_double, read_le_u64, read_string_operand, read_varint, small_dict_ref,
};
use crate::dictionary::Dict;
use serde::de::{self, Deserialize, Visitor};
use std::fmt;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug)]
enum Cause {
    Format(ParseError),
    Data(String),
    Unsupported(&'static str),
}

#[derive(Clone, Debug)]
struct Error {
    cause: Cause,
    pos: Option<usize>,
}

impl Error {
    const fn format(pos: usize, error: ParseError) -> Self {
        Self {
            cause: Cause::Format(error),
            pos: Some(pos),
        }
    }

    const fn unsupported(request: &'static str) -> Self {
        Self {
            cause: Cause::Unsupported(request),
            pos: None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(pos) = self.pos {
            write!(f, "at byte {pos}: ")?;
        }
        match &self.cause {
            Cause::Format(error) => error.fmt(f),
            Cause::Data(message) => f.write_str(message),
            Cause::Unsupported(request) => write!(f, "unsupported {request}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.cause {
            Cause::Format(error) => Some(error),
            _ => None,
        }
    }
}

impl de::Error for Error {
    fn custom<T: fmt::Display>(msg: T) -> Self {
        Self {
            cause: Cause::Data(msg.to_string()),
            pos: None,
        }
    }
}

struct Deserializer<'de> {
    source: BufferByteSource<'de>,
    dict: &'de Dict,
    first_error: Option<Error>,
}

#[allow(dead_code)] // Private until the framed decoder calls it.
fn decode<'de, T: Deserialize<'de>>(
    source: BufferByteSource<'de>,
    dict: &'de Dict,
) -> Result<T, Error> {
    let start = source.pos();
    let mut de = Deserializer {
        source,
        dict,
        first_error: None,
    };
    let result = T::deserialize(&mut de);
    if let Some(error) = de.first_error {
        return Err(error);
    }
    let value = result.map_err(|mut error| {
        error.pos.get_or_insert(de.source.pos());
        error
    })?;
    if de.source.pos() == start {
        return Err(Error::format(start, ParseError::new("Missing root value")));
    }
    if de.source.peek().is_some() {
        return Err(Error::format(
            de.source.pos(),
            ParseError::new("Trailing payload"),
        ));
    }
    Ok(value)
}

impl<'de> Deserializer<'de> {
    // A custom target can catch or replace an error returned by a nested call.
    fn remember(&mut self, mut error: Error) -> Error {
        error.pos.get_or_insert(self.source.pos());
        self.first_error.get_or_insert_with(|| error.clone());
        error
    }

    fn operand_error(source: &BufferByteSource, error: ParseError) -> Error {
        let pos = if error.is_incomplete() {
            source.end_pos()
        } else {
            source.pos() - 1
        };
        Error::format(pos, error)
    }

    fn scalar<V: Visitor<'de>>(&mut self, visitor: V, bytes: bool) -> Result<V::Value, Error> {
        let source = &mut self.source;
        let start = source.pos();
        let end = source.end_pos();
        let parse = |error: ParseError| {
            Error::format(if error.is_incomplete() { end } else { start }, error)
        };
        let tag = source
            .next_byte()
            .ok_or_else(|| parse(ParseError::incomplete("Expected value")))?;
        let raw = if let Some(index) = small_dict_ref(tag) {
            self.dict.at(index).map_err(parse)?
        } else if tag & SMALL_INT_NEGATIVE != 0 {
            let n = tag & 0x1f;
            return if tag >= SMALL_INT_POSITIVE || n == 0 {
                visitor.visit_u64(n.into())
            } else {
                visitor.visit_i64(-i64::from(n))
            };
        } else if let Some(len) = inline_string_len(tag) {
            source.read_bytes(len).map_err(parse)?
        } else {
            match Marker::try_from(tag) {
                Ok(Marker::Null) => return visitor.visit_unit(),
                Ok(Marker::True | Marker::False) => {
                    return visitor.visit_bool(tag == Marker::True as u8);
                }
                Ok(Marker::Double) => {
                    return visitor.visit_f64(read_double(source).map_err(parse)?);
                }
                Ok(Marker::Timestamp | Marker::PosInt64) => {
                    return visitor.visit_u64(read_le_u64(source).map_err(parse)?);
                }
                Ok(Marker::Varint) => {
                    return visitor.visit_u64(
                        read_varint(source).map_err(|e| Self::operand_error(source, e))?,
                    );
                }
                Ok(Marker::NegVarint | Marker::NegInt64) => {
                    let magnitude = if tag == Marker::NegVarint as u8 {
                        read_varint(source)
                    } else {
                        read_le_u64(source)
                    }
                    .map_err(|e| Self::operand_error(source, e))?;
                    if magnitude == 0 {
                        return visitor.visit_u64(0);
                    }
                    let n = i64::try_from(-i128::from(magnitude))
                        .map_err(|_| parse(ParseError::new("Signed int overflows i64")))?;
                    return visitor.visit_i64(n);
                }
                Ok(Marker::DictRef) => self
                    .dict
                    .at(read_string_operand(source).map_err(|e| Self::operand_error(source, e))?)
                    .map_err(parse)?,
                Ok(Marker::String) => {
                    let len =
                        read_string_operand(source).map_err(|e| Self::operand_error(source, e))?;
                    source.read_bytes(len).map_err(parse)?
                }
                Ok(Marker::ArrayStart | Marker::ObjectStart) => {
                    return Err(Error {
                        cause: Cause::Unsupported("container"),
                        pos: Some(start),
                    });
                }
                _ => {
                    return Err(parse(ParseError::new(format!(
                        "Unexpected value marker 0x{tag:02x}"
                    ))));
                }
            }
        };
        if bytes {
            visitor.visit_borrowed_bytes(raw)
        } else {
            visitor.visit_borrowed_str(std::str::from_utf8(raw).map_err(de::Error::custom)?)
        }
    }
}

macro_rules! unsupported {
    ($($method:ident $(, $arg:ty)*;)*) => {$(
        fn $method<V: Visitor<'de>>(self, $(_: $arg,)* _: V) -> Result<V::Value, Error> {
            Err(self.remember(Error::unsupported(stringify!($method))))
        }
    )*};
}

impl<'de> de::Deserializer<'de> for &mut Deserializer<'de> {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.scalar(visitor, false).map_err(|e| self.remember(e))
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.scalar(visitor, true).map_err(|e| self.remember(e))
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if self.source.peek() == Some(Marker::Null as u8) {
            self.source.next_byte();
            visitor.visit_none()
        } else {
            visitor.visit_some(&mut *self)
        }
        .map_err(|e| self.remember(e))
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor
            .visit_newtype_struct(&mut *self)
            .map_err(|e| self.remember(e))
    }

    // Serde's integer visitors check sign and target width directly from i64/u64.
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        unit unit_struct identifier
    }

    unsupported! {
        deserialize_seq;
        deserialize_tuple, usize;
        deserialize_tuple_struct, &'static str, usize;
        deserialize_map;
        deserialize_struct, &'static str, &'static [&'static str];
        deserialize_enum, &'static str, &'static [&'static str];
        deserialize_ignored_any;
    }
}
