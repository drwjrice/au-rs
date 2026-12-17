use super::*;
use serde::Deserialize;

const OFFSET: usize = 321;

fn read<'de, T: Deserialize<'de>>(input: &'de [u8], dict: &'de Dict) -> Result<T, Error> {
    decode(BufferByteSource::with_offset(input, OFFSET), dict)
}

#[derive(Debug, PartialEq)]
enum Any<'a> {
    Unit,
    Bool(bool),
    Signed(i64),
    Unsigned(u64),
    DoubleBits(u64),
    Text(&'a str),
}

struct Probe;

impl<'de> Visitor<'de> for Probe {
    type Value = Any<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a scalar")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Any::Unit)
    }
    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
        Ok(Any::Bool(value))
    }
    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
        Ok(Any::Unsigned(value))
    }
    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
        Ok(Any::Signed(value))
    }
    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
        Ok(Any::DoubleBits(value.to_bits()))
    }
    fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E> {
        Ok(Any::Text(value))
    }
}

impl<'de> Deserialize<'de> for Any<'de> {
    fn deserialize<D: de::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        assert!(de.is_human_readable());
        de.deserialize_any(Probe)
    }
}

fn fixed(marker: Marker, bits: u64) -> Vec<u8> {
    let mut input = vec![marker as u8];
    input.extend(bits.to_le_bytes());
    input
}

#[test]
fn scalars() {
    #[derive(Debug, Deserialize, PartialEq)]
    struct Timestamp(u64);

    let dict = Dict::new(0);
    let timestamp = fixed(Marker::Timestamp, 42);

    macro_rules! case {
        ($input:expr, $ty:ty, $value:expr, $any:expr) => {{
            let input: &[u8] = $input;

            let typed = read::<$ty>(input, &dict).unwrap();
            let any = read::<Any>(input, &dict).unwrap();

            assert_eq!(typed, $value);
            assert_eq!(any, $any);
        }};
    }

    case!(&[0], (), (), Any::Unit);
    case!(&[0], Option<bool>, None, Any::Unit);
    case!(&[1], Option<bool>, Some(true), Any::Bool(true));
    case!(&[2], bool, false, Any::Bool(false));
    case!(&[0x60], u8, 0, Any::Unsigned(0));
    case!(&[0x7f], u8, 31, Any::Unsigned(31));
    case!(&[0x5f], i8, -31, Any::Signed(-31));
    case!(&[6, 32], u16, 32, Any::Unsigned(32));
    case!(&[7, 32], i16, -32, Any::Signed(-32));
    case!(&[7, 128, 1], i8, -128, Any::Signed(-128));
    case!(&timestamp, Timestamp, Timestamp(42), Any::Unsigned(42));
    case!(&[6, 42], Timestamp, Timestamp(42), Any::Unsigned(42));

    for input in [
        fixed(Marker::PosInt64, u64::MAX),
        vec![6, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1],
    ] {
        case!(&input, u64, u64::MAX, Any::Unsigned(u64::MAX));
        case!(&input, u128, u128::from(u64::MAX), Any::Unsigned(u64::MAX));
        case!(&input, i128, i128::from(u64::MAX), Any::Unsigned(u64::MAX));
    }
    for input in [
        fixed(Marker::NegInt64, 1 << 63),
        vec![7, 128, 128, 128, 128, 128, 128, 128, 128, 128, 1],
    ] {
        case!(&input, i64, i64::MIN, Any::Signed(i64::MIN));
        case!(&input, i128, i128::from(i64::MIN), Any::Signed(i64::MIN));
    }
}

#[test]
fn doubles() {
    let dict = Dict::new(0);
    for value in [-0.0, 1.25, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let input = fixed(Marker::Double, value.to_bits());

        let typed = read::<f64>(&input, &dict).unwrap();
        let any = read::<Any>(&input, &dict).unwrap();

        assert_eq!(typed.to_bits(), value.to_bits());
        assert_eq!(any, Any::DoubleBits(value.to_bits()));
    }
}

#[test]
fn borrowed_strings() {
    let mut dict = Dict::new(0);
    dict.add(1, b"x".to_vec());
    dict.add(2, vec![255]);
    let inline = [0x21, b'x'];
    let long = [5, 1, b'x'];
    let entry = dict.at(0).unwrap();

    for (input, expected) in [
        (&inline[..], &inline[1..]),
        (&long, &long[2..]),
        (&[0x80], entry),
        (&[10, 0], entry),
    ] {
        let text = read::<&str>(input, &dict).unwrap();
        let bytes = read::<&[u8]>(input, &dict).unwrap();
        let any = read::<Any>(input, &dict).unwrap();

        assert!(std::ptr::eq(text.as_bytes(), expected));
        assert!(std::ptr::eq(bytes, expected));
        assert_eq!(any, Any::Text("x"));
        assert_eq!(read::<String>(input, &dict).unwrap(), "x");
        assert_eq!(read::<char>(input, &dict).unwrap(), 'x');
    }

    let invalid = [0x21, 255];
    for (input, expected) in [
        (&invalid[..], &invalid[1..]),
        (&[0x81], dict.at(1).unwrap()),
    ] {
        let bytes = read::<&[u8]>(input, &dict).unwrap();
        let text = read::<&str>(input, &dict).unwrap_err();
        let any = read::<Any>(input, &dict).unwrap_err();

        assert!(std::ptr::eq(bytes, expected));
        for error in [text, any] {
            assert!(matches!(error.cause, Cause::Data(_)));
            assert_eq!(error.pos, Some(OFFSET + input.len()));
        }
    }
}

#[test]
fn type_range_and_custom_errors() {
    #[derive(Debug)]
    struct Reject;
    impl<'de> Deserialize<'de> for Reject {
        fn deserialize<D: de::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            bool::deserialize(de)?;
            Err(de::Error::custom("rejected"))
        }
    }

    let dict = Dict::new(0);
    let large = fixed(Marker::PosInt64, u64::MAX);

    let errors = [
        (read::<bool>(&[0x61], &dict).unwrap_err(), 1),
        (read::<u8>(&[0x41], &dict).unwrap_err(), 1),
        (read::<u128>(&[0x41], &dict).unwrap_err(), 1),
        (read::<u8>(&[6, 128, 2], &dict).unwrap_err(), 3),
        (read::<i8>(&[7, 129, 1], &dict).unwrap_err(), 3),
        (read::<i64>(&large, &dict).unwrap_err(), 9),
        (read::<Reject>(&[1, 0], &dict).unwrap_err(), 1),
    ];

    for (error, consumed) in errors {
        assert!(matches!(error.cause, Cause::Data(_)));
        assert_eq!(error.pos, Some(OFFSET + consumed));
    }
}

#[test]
fn format_errors() {
    let dict = Dict::new(0);
    let overflow = fixed(Marker::NegInt64, (1 << 63) + 1);
    let cases: &[(&[u8], usize)] = &[
        (&[], 0),
        (&[0, 1], 1),
        (&[15], 0),
        (&[0x80], 0),
        (&[10, 1], 0),
        (&[6, 128], 2),
        (&[6, 128, 128, 128, 128, 128, 128, 128, 128, 128, 128], 10),
        (&[3, 0], 2),
        (&[0x23, 1], 2),
        (&overflow, 0),
    ];

    for &(input, relative) in cases {
        let error = read::<Any>(input, &dict).unwrap_err();

        assert!(matches!(error.cause, Cause::Format(_)));
        assert_eq!(error.pos, Some(OFFSET + relative));
    }
}

#[test]
fn caught_errors_still_fail_decode() {
    #[derive(Debug)]
    struct Catch;

    impl<'de> Deserialize<'de> for Catch {
        fn deserialize<D: de::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            let _ = u64::deserialize(de);
            Ok(Self)
        }
    }

    #[derive(Debug, Deserialize)]
    struct Wrapped(Catch);

    let dict = Dict::new(0);

    let marker = read::<Catch>(&[15], &dict).unwrap_err();
    let truncated = read::<Option<Wrapped>>(&[6, 128], &dict).unwrap_err();
    let mismatch = read::<Option<Wrapped>>(&[1], &dict).unwrap_err();
    let trailing = read::<Catch>(&[1, 0], &dict).unwrap_err();

    assert!(matches!(marker.cause, Cause::Format(e) if !e.is_incomplete()));
    assert_eq!(marker.pos, Some(OFFSET));
    assert!(matches!(truncated.cause, Cause::Format(e) if e.is_incomplete()));
    assert_eq!(truncated.pos, Some(OFFSET + 2));
    for error in [mismatch, trailing] {
        assert!(matches!(error.cause, Cause::Data(_)));
        assert_eq!(error.pos, Some(OFFSET + 1));
    }
}

#[test]
fn unsupported_requests() {
    let dict = Dict::new(0);

    let errors = [
        read::<Any>(&[11, 12], &dict).unwrap_err(),
        read::<Vec<u8>>(&[11, 12], &dict).unwrap_err(),
        read::<(bool,)>(&[11, 1, 12], &dict).unwrap_err(),
        read::<std::collections::BTreeMap<String, bool>>(&[13, 14], &dict).unwrap_err(),
        read::<Result<(), ()>>(&[0], &dict).unwrap_err(),
        read::<de::IgnoredAny>(&[0], &dict).unwrap_err(),
    ];

    for error in errors {
        assert!(matches!(error.cause, Cause::Unsupported(_)));
        assert_eq!(error.pos, Some(OFFSET));
    }
}
