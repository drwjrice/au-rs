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
