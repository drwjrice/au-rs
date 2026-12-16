mod common;

use au::{
    byte_source::BufferByteSource,
    decoder::parse_record,
    encoder::AuEncoder,
    handler::{RecordHandler, ValueHandler},
    streaming::{DecodeStatus, RecordKind, StreamDecoder},
};
use common::StringCollectingJsonHandler;
use serde_json::{Value, json};

fn fixture(count: usize) -> Vec<u8> {
    let mut encoder = AuEncoder::new();
    let mut bytes = Vec::new();
    for i in 0..count {
        encoder.encode(
            |w| {
                w.map(|w| {
                    w.key("key");
                    w.value_str(if i % 2 == 0 { "first" } else { "second" });
                });
            },
            |a, b| {
                bytes.extend_from_slice(a);
                bytes.extend_from_slice(b);
                a.len() + b.len()
            },
        );
    }
    bytes
}

fn drain(
    decoder: &mut StreamDecoder,
    handler: &mut StringCollectingJsonHandler,
    values: &mut Vec<Value>,
) {
    while let DecodeStatus::Record(kind) = decoder.next_record(handler).unwrap() {
        if kind == RecordKind::Value {
            values.push(handler.take_result().unwrap());
        }
    }
}

#[test]
fn every_split_and_concatenation() {
    let mut bytes = fixture(8);
    bytes.extend(fixture(4));
    for split in 0..=bytes.len() {
        let mut decoder = StreamDecoder::new(4096).unwrap();
        let mut handler = StringCollectingJsonHandler::new();
        let mut values = Vec::new();
        decoder.feed(&bytes[..split]).unwrap();
        drain(&mut decoder, &mut handler, &mut values);
        // Repeated temporary EOF must neither replay callbacks nor clear dictionaries.
        drain(&mut decoder, &mut handler, &mut values);
        decoder.feed(&bytes[split..]).unwrap();
        drain(&mut decoder, &mut handler, &mut values);
        decoder.finish().unwrap();
        assert_eq!(decoder.position(), bytes.len());
        assert_eq!(
            values,
            (0..12)
                .map(|i| json!({"key": if i % 2 == 0 { "first" } else { "second" }}))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn long_clear_interval_bounds_input_not_history() {
    let bytes = fixture(3000);
    let mut decoder = StreamDecoder::new(128).unwrap();
    let mut handler = StringCollectingJsonHandler::new();
    let mut values = Vec::new();
    for chunk in bytes.chunks(7) {
        assert_eq!(decoder.feed(chunk).unwrap(), chunk.len());
        drain(&mut decoder, &mut handler, &mut values);
    }
    decoder.finish().unwrap();
    assert_eq!(values.len(), 3000);
    assert!(decoder.peak_capacity() <= 128);
    assert_eq!(values[2999], json!({"key": "second"}));
}

#[test]
fn partial_value_has_no_callbacks_and_can_resume_after_finish() {
    struct Counter(usize);
    impl ValueHandler for Counter {
        fn on_object_start(&mut self) {
            self.0 += 1;
        }
    }
    let bytes = fixture(1);
    let mut decoder = StreamDecoder::new(1024).unwrap();
    let mut handler = Counter(0);
    decoder.feed(&bytes[..bytes.len() - 1]).unwrap();
    while let DecodeStatus::Record(_) = decoder.next_record(&mut handler).unwrap() {}
    assert_eq!(handler.0, 0);
    assert!(decoder.finish().unwrap_err().is_incomplete());
    decoder.feed(&bytes[bytes.len() - 1..]).unwrap();
    assert_eq!(
        decoder.next_record(&mut handler).unwrap(),
        DecodeStatus::Record(RecordKind::Value)
    );
    assert_eq!(handler.0, 1);
    decoder.finish().unwrap();
}

#[test]
fn record_limit_is_enforced_without_overshoot() {
    let mut decoder = StreamDecoder::new(16).unwrap();
    // A string in a dictionary-add much larger than the allowed pending record.
    let bytes = [
        b'A',
        0,
        0,
        0,
        0,
        0x20 | 31,
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
        b'x',
    ];
    assert_eq!(decoder.feed(&bytes).unwrap(), 16);
    let mut handler = StringCollectingJsonHandler::new();
    assert!(
        decoder
            .next_record(&mut handler)
            .unwrap_err()
            .message()
            .contains("exceeds")
    );
    assert!(decoder.peak_capacity() <= 16);
    assert!(decoder.next_record(&mut handler).is_err());
}

#[test]
fn malformed_complete_value_is_terminal_without_callback_replay() {
    struct Counter(usize);
    impl ValueHandler for Counter {
        fn on_string_start(&mut self, _: usize, _: usize) {
            self.0 += 1;
        }
    }
    let mut decoder = StreamDecoder::new(64).unwrap();
    let mut handler = Counter(0);
    // Complete V framing, but a string claims 31 bytes within a one-byte value.
    decoder
        .feed(b"C\x61\x0f\nV\x04\x00\x00\x00\x03\x3f\x0f\n")
        .unwrap();
    assert_eq!(
        decoder.next_record(&mut handler).unwrap(),
        DecodeStatus::Record(RecordKind::DictionaryClear)
    );
    assert!(
        !decoder
            .next_record(&mut handler)
            .unwrap_err()
            .is_incomplete()
    );
    assert_eq!(handler.0, 1);
    assert!(decoder.next_record(&mut handler).is_err());
    assert!(decoder.feed(b"more").is_err());
    assert_eq!(handler.0, 1);
}

#[test]
fn offset_source_reports_absolute_callbacks_and_local_consumption() {
    struct Positions(Vec<usize>);
    impl RecordHandler for Positions {
        fn on_record_start(&mut self, pos: usize) {
            self.0.push(pos);
        }
    }
    let mut source = BufferByteSource::with_offset(b"C\x61\x0f\n", 1000);
    let mut positions = Positions(Vec::new());
    parse_record(&mut source, &mut positions).unwrap();
    assert_eq!(positions.0, vec![1000]);
    assert_eq!(source.pos(), 1004);
    assert_eq!(source.end_pos(), 1004);
    assert_eq!(source.consumed(), 4);
}

#[test]
fn callback_coordinates_survive_compaction() {
    use au::{decoder::parse_stream, dictionary::Dictionary, record_handler::AuRecordHandler};
    #[derive(Default)]
    struct Positions(Vec<(usize, usize)>);
    impl ValueHandler for Positions {
        fn on_string_start(&mut self, pos: usize, len: usize) {
            self.0.push((pos, len));
        }
    }
    let bytes = fixture(40);
    let mut expected = Positions::default();
    parse_stream(
        &mut BufferByteSource::new(&bytes),
        &mut AuRecordHandler::new(&mut Dictionary::new(), &mut expected),
        true,
    )
    .unwrap();
    let mut actual = Positions::default();
    let mut decoder = StreamDecoder::new(128).unwrap();
    for chunk in bytes.chunks(5) {
        decoder.feed(chunk).unwrap();
        while let DecodeStatus::Record(_) = decoder.next_record(&mut actual).unwrap() {}
    }
    decoder.finish().unwrap();
    assert_eq!(actual.0, expected.0);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_pending_wakeup_and_cancel_preserve_partial_record() {
    use au::streaming::tokio::AsyncReader;
    use std::{
        future::{Future, poll_fn},
        pin::pin,
        task::Poll,
    };
    use tokio::io::AsyncWriteExt;

    #[derive(Default)]
    struct Counter(usize);
    impl ValueHandler for Counter {
        fn on_object_start(&mut self) {
            self.0 += 1;
        }
    }

    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let bytes = fixture(1);
            let (mut writer, source) = tokio::io::duplex(bytes.len());
            writer.write_all(&bytes[..bytes.len() - 1]).await.unwrap();
            let mut reader = AsyncReader::new(source, 7, 128).unwrap();
            let mut handler = Counter::default();

            // Drain framing records, then cancel a future after it has consumed
            // the available prefix and registered for a real duplex wakeup.
            loop {
                let result = {
                    let mut next = pin!(reader.next_record(&mut handler));
                    poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await
                };
                match result {
                    Poll::Ready(Ok(DecodeStatus::Record(kind))) => {
                        assert_ne!(kind, RecordKind::Value);
                    }
                    Poll::Pending => break,
                    other => panic!("unexpected result: {other:?}"),
                }
            }
            assert_eq!(handler.0, 0);
            assert!(reader.decoder().pending() > 0);
            assert!(reader.finish().unwrap_err().is_incomplete());

            let last = bytes[bytes.len() - 1];
            let writer_task = tokio::spawn(async move {
                // The resumed read must suspend before the final byte arrives.
                tokio::task::yield_now().await;
                writer.write_all(&[last]).await.unwrap();
            });
            let mut saw_pending = false;
            let status = poll_fn(|cx| {
                let result = reader.poll_next_record(cx, &mut handler);
                saw_pending |= result.is_pending();
                result
            })
            .await
            .unwrap();
            assert!(saw_pending);
            assert_eq!(status, DecodeStatus::Record(RecordKind::Value));
            assert_eq!(handler.0, 1);
            writer_task.await.unwrap();
            assert_eq!(
                reader.next_record(&mut handler).await.unwrap(),
                DecodeStatus::NeedMore
            );
            assert_eq!(handler.0, 1);
            assert_eq!(reader.decoder().position(), bytes.len());
            reader.finish().unwrap();
        });
}
