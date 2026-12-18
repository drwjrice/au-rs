#![cfg(feature = "serde")]

use au::error::DecodeErrorKind::{self, Data, Format, Limit};
use au::handler::ValueHandler;
use au::streaming::{DecodeStatus, RecordKind, Step, StreamDecoder};
use serde::{Deserialize, de::DeserializeOwned};

const HEADER: &[u8] = b"HAU\x61\x20\x0f\n";
const CLEAR: &[u8] = b"C\x61\x0f\n";
const ADD: &[u8] = b"A\x04\0\0\0\x21x\x0f\n";
const PAIR: &[u8] = b"V\x09\0\0\0\x07\x0b\x80\x21y\x0c\x0f\n";

struct Ignore;
impl ValueHandler for Ignore {}

#[test]
fn scoped_borrows_survive_second_pass_and_advance_once() {
    let mut decoder = StreamDecoder::new(64).unwrap();
    let prefix = [CLEAR, ADD, &PAIR[..12]].concat();
    decoder.feed(&prefix).unwrap();
    let mut metadata = || decoder.next_scoped::<()>(|_| unreachable!()).unwrap();

    let clear = metadata();
    let add = metadata();
    let partial = metadata();
    let start = decoder.position();
    decoder.feed(&PAIR[12..]).unwrap();
    let step = decoder
        .next_scoped(|value| {
            let (dict, inline) = value.deserialize::<(&str, &str)>()?;
            let (x, y) = value.deserialize::<(&[u8], &[u8])>()?;

            assert!(std::ptr::eq(dict.as_bytes(), x));
            assert!(std::ptr::eq(inline.as_bytes(), y));
            Ok((dict == "x", inline == "y"))
        })
        .unwrap();

    assert_eq!(clear, Step::DictionaryClear);
    assert_eq!(add, Step::DictionaryAdd);
    assert_eq!(partial, Step::NeedMore);
    assert_eq!(start, CLEAR.len() + ADD.len());
    assert_eq!(step, Step::Value((true, true)));
    assert_eq!(decoder.position() - start, PAIR.len());
    decoder.finish().unwrap();
}

fn framed(payload: &[u8]) -> StreamDecoder {
    let mut input = [CLEAR, b"V\x04\0\0\0"].concat();
    let len = payload.len() + 2;
    assert!(len < 16384);
    if len >= 128 {
        input.extend([len as u8 | 128, (len >> 7) as u8]);
    } else {
        input.push(len as u8);
    }
    input.extend(payload);
    input.extend(b"\x0f\n");
    let mut decoder = StreamDecoder::new(input.len()).unwrap();
    decoder.feed(&input).unwrap();
    assert_eq!(
        decoder.next_deserialized::<()>().unwrap(),
        Step::DictionaryClear
    );
    decoder
}

#[derive(Deserialize)]
struct Tag<'a> {
    kind: &'a str,
    version: u8,
}

fn select(value: &mut au::streaming::Value<'_>) -> Result<Option<u8>, au::error::DecodeError> {
    #[derive(Deserialize)]
    struct Event {
        id: u8,
    }

    let tag: Tag<'_> = value.deserialize()?;
    if tag.kind == "update" && tag.version == 1 {
        Ok(Some(value.deserialize::<Event>()?.id))
    } else {
        Ok(None)
    }
}

#[test]
fn late_tags_select_only_known_shapes() {
    for (tail, expected) in [
        (
            b"$kind&update'version\x61\x22id\x67\x0e".as_slice(),
            Some(7),
        ),
        (b"$kind&update'version\x62\x0e", None),
        (b"$kind&future'version\x61\x0e", None),
    ] {
        let mut payload = b"\x0d$junk\x0b".to_vec();
        payload.extend([0x61; 8192]);
        payload.push(0x0c);
        payload.extend(tail);
        let mut decoder = framed(&payload);

        let step = decoder.next_scoped(select).unwrap();

        assert_eq!(step, Step::Value(expected));
        decoder.finish().unwrap();
    }
}

#[test]
fn duplicate_discriminators_and_versions_reject_projection() {
    for duplicate in [b"$kind&future".as_slice(), b"'version\x62"] {
        let mut decoder = framed(
            &[
                b"\x0d$kind&update'version\x61".as_slice(),
                duplicate,
                b"\x0e",
            ]
            .concat(),
        );

        let error = decoder.next_scoped(select).unwrap_err();

        assert_eq!(error.kind(), Data);
        assert!(error.message().contains("duplicate field"));
        assert_eq!(decoder.position(), CLEAR.len());
    }
}

#[test]
fn skipped_suffix_is_validated_even_without_inspection() {
    let payload = b"\x0d$kind&future'version\x61$junk\x0b\x80\x0c\x0e";
    let mut untouched = framed(payload);
    let mut projected = framed(payload);

    let error = untouched.next_scoped(|_| Ok(())).unwrap_err();
    let skipped = projected.next_scoped(select).unwrap_err();

    assert_eq!(error.kind(), Format);
    assert_eq!(error.position(), CLEAR.len() + 6 + payload.len() - 3);
    assert_eq!(skipped, error);
    assert_eq!(untouched.position(), CLEAR.len());
    assert_eq!(projected.position(), CLEAR.len());
}

#[test]
fn suppressed_second_pass_error_latches_across_apis() {
    let mut decoder = framed(b"\x61");
    let mut first = None;

    let error = decoder
        .next_scoped(|value| {
            let number = value.deserialize::<u8>()?;
            first = value.deserialize::<&str>().err();
            assert_eq!(value.deserialize::<u8>().err(), first);
            Ok(number)
        })
        .unwrap_err();
    let owned = decoder.next_deserialized::<u8>().unwrap_err();
    let callback = decoder.next_record(&mut Ignore).unwrap_err();

    assert_eq!(error.kind(), Data);
    assert_eq!(error, first.unwrap());
    assert_eq!(owned, error);
    assert_eq!(callback.message(), error.message());
    assert_eq!(decoder.position(), CLEAR.len());
}

#[test]
fn every_split_matches_callback_steps_and_offsets() {
    let input = [HEADER, CLEAR, ADD, PAIR].concat();
    for split in 0..=input.len() {
        let mut typed = StreamDecoder::new(input.len()).unwrap();
        let mut callback = StreamDecoder::new(input.len()).unwrap();
        let mut steps = Vec::new();

        for bytes in [&input[..split], &input[split..]] {
            typed.feed(bytes).unwrap();
            callback.feed(bytes).unwrap();
            loop {
                let start = typed.position();
                let step = typed.next_deserialized::<(String, String)>().unwrap();
                let status = callback.next_record(&mut Ignore).unwrap();

                assert_eq!(typed.position(), callback.position());
                let kind = match step {
                    Step::Header => RecordKind::Header,
                    Step::DictionaryClear => RecordKind::DictionaryClear,
                    Step::DictionaryAdd => RecordKind::DictionaryAdd,
                    Step::Value(_) => RecordKind::Value,
                    Step::NeedMore => {
                        assert_eq!(status, DecodeStatus::NeedMore);
                        assert_eq!(typed.position(), start);
                        break;
                    }
                };
                assert_eq!(status, DecodeStatus::Record(kind));
                steps.push((step, typed.position()));
            }
            if typed.pending() != 0 {
                assert!(typed.finish().unwrap_err().is_incomplete());
            }
        }

        typed.finish().unwrap();
        assert_eq!(
            steps,
            [
                (Step::Header, 7),
                (Step::DictionaryClear, 11),
                (Step::DictionaryAdd, 20),
                (Step::Value(("x".into(), "y".into())), 33),
            ]
        );
    }
}

#[test]
fn owned_strings_survive_refill_and_dictionary_replacement() {
    let mut decoder = StreamDecoder::new(13).unwrap();
    let input = [CLEAR, ADD, PAIR, CLEAR, b"A\x04\0\0\0\x21z\x0f\n", PAIR].concat();
    let mut reader = input.as_slice();
    let mut values = Vec::new();

    loop {
        match decoder.next_deserialized::<(String, String)>().unwrap() {
            Step::NeedMore => {
                if decoder.read_from(&mut reader, 8).unwrap() == 0 {
                    break;
                }
            }
            Step::Value(pair) => values.push(pair),
            _ => {}
        }
    }

    decoder.finish().unwrap();
    assert_eq!(values, [("x".into(), "y".into()), ("z".into(), "y".into())]);
}

fn rejects<T: DeserializeOwned + std::fmt::Debug>(
    bad: &[u8],
    kind: DecodeErrorKind,
    relative: usize,
) {
    let mut decoder = StreamDecoder::new(1024).unwrap();
    decoder.feed(CLEAR).unwrap();
    assert_eq!(
        decoder.next_record(&mut Ignore).unwrap(),
        DecodeStatus::Record(RecordKind::DictionaryClear)
    );
    decoder.feed(bad).unwrap();
    let mut good = *b"V\0\0\0\0\x03\x61\x0f\n";
    good[1..5].copy_from_slice(&((CLEAR.len() + bad.len()) as u32).to_le_bytes());
    decoder.feed(&good).unwrap();

    let error = decoder.next_deserialized::<T>().unwrap_err();
    let retry = decoder.next_deserialized::<u8>().unwrap_err();
    let callback = decoder.next_record(&mut Ignore).unwrap_err();

    assert_eq!(
        (error.kind(), error.position()),
        (kind, CLEAR.len() + relative)
    );
    assert_eq!(retry, error);
    assert!(!callback.is_incomplete());
    assert_eq!(callback.message(), error.message());
    assert_eq!(decoder.finish().unwrap_err().message(), error.message());
    assert_eq!(decoder.feed(CLEAR).unwrap_err().message(), error.message());
    assert_eq!(decoder.position(), CLEAR.len());
    assert_eq!(decoder.pending(), bad.len() + good.len());
}

#[test]
fn late_batch_failure_and_custom_rejection_latch() {
    #[derive(Debug)]
    struct Reject;
    impl<'de> Deserialize<'de> for Reject {
        fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            u8::deserialize(de)?;
            Err(serde::de::Error::custom("rejected"))
        }
    }

    rejects::<Vec<u8>>(b"V\x04\0\0\0\x08\x0b\x61\x62\x21x\x0c\x0f\n", Data, 11);
    rejects::<Reject>(b"V\x04\0\0\0\x03\x61\x0f\n", Data, 7);
}

#[test]
fn positioned_format_and_limit_errors_latch() {
    rejects::<u8>(b"V\x04\0\0\0\x04\x61\x62\x0f\n", Format, 7);
    rejects::<u8>(b"V\x04\0\0\0\x03\x61\x0f!", Format, 8);
    rejects::<String>(b"V\x04\0\0\0\x03\x21\x0f\n", Format, 7);
    rejects::<String>(b"V\x04\0\0\0\x03\x80\x0f\n", Format, 6);
    rejects::<u8>(b"V\x04\0\0\0\x80\x08", Limit, 0);
    rejects::<u8>(b"A\x04\0\0\0\x21x\x00", Format, 7);
    rejects::<u8>(b"HAU\x62", Format, 3);
}

#[test]
fn callback_framing_failure_is_terminal_for_typed_calls() {
    let mut decoder = StreamDecoder::new(32).unwrap();
    decoder.feed(b"C\x61\x0f!").unwrap();

    let callback = decoder.next_record(&mut Ignore).unwrap_err();
    let typed = decoder.next_deserialized::<u8>().unwrap_err();

    assert_eq!(typed.message(), callback.message());
    assert_eq!((typed.kind(), typed.position()), (Format, 3));
    assert_eq!(decoder.position(), 0);
}
