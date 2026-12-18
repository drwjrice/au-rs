use super::*;
use serde::de::{Deserializer, Error, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer};
use std::fmt;

// A header is absent from the remaining map. Even null means it was repeated.
#[derive(Default)]
struct Consumed;

impl<'de> Deserialize<'de> for Consumed {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(D::Error::custom("duplicate header"))
    }
}

#[derive(Deserialize)]
struct Note {
    #[serde(default, rename = "timestamp")]
    _timestamp: Consumed,
    #[serde(default, rename = "kind")]
    _kind: Consumed,
    text: String,
}

#[derive(Deserialize)]
struct Collection {
    #[serde(default, rename = "timestamp")]
    _timestamp: Consumed,
    #[serde(default, rename = "kind")]
    _kind: Consumed,
    #[serde(deserialize_with = "children")]
    items: Vec<Child>,
}

#[derive(Deserialize)]
struct Text {
    #[serde(default, rename = "kind")]
    _kind: Consumed,
    text: String,
}

#[derive(Deserialize)]
struct Point {
    #[serde(default, rename = "kind")]
    _kind: Consumed,
    x: i32,
    y: i32,
    label: Option<String>,
}

fn header<'de, M: MapAccess<'de>, T: Deserialize<'de>>(
    map: &mut M,
    key: &'static str,
) -> Result<T, M::Error> {
    if map.next_key::<&str>()? != Some(key) {
        return Err(M::Error::missing_field(key));
    }
    map.next_value()
}

struct Hybrid<T>(T);
struct RootVisitor;

impl<'de> Deserialize<'de> for Hybrid<Root> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(RootVisitor)
    }
}

impl<'de> Visitor<'de> for RootVisitor {
    type Value = Hybrid<Root>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a root starting with timestamp and kind")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let timestamp = header(&mut map, "timestamp")?;
        let kind: &str = header(&mut map, "kind")?;
        let rest = MapAccessDeserializer::new(map);
        match kind {
            "note" => {
                let Note { text, .. } = Note::deserialize(rest)?;
                Ok(Hybrid(Root::Note { timestamp, text }))
            }
            "collection" => {
                let Collection { items, .. } = Collection::deserialize(rest)?;
                Ok(Hybrid(Root::Collection { timestamp, items }))
            }
            _ => Err(M::Error::unknown_variant(kind, &["note", "collection"])),
        }
    }
}

struct ChildVisitor;

impl<'de> Deserialize<'de> for Hybrid<Child> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_map(ChildVisitor)
    }
}

impl<'de> Visitor<'de> for ChildVisitor {
    type Value = Hybrid<Child>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a child starting with kind")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let kind: &str = header(&mut map, "kind")?;
        let rest = MapAccessDeserializer::new(map);
        match kind {
            "text" => {
                let Text { text, .. } = Text::deserialize(rest)?;
                Ok(Hybrid(Child::Text { text }))
            }
            "point" => {
                let Point { x, y, label, .. } = Point::deserialize(rest)?;
                Ok(Hybrid(Child::Point { x, y, label }))
            }
            _ => Err(M::Error::unknown_variant(kind, &["text", "point"])),
        }
    }
}

fn children<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<Child>, D::Error> {
    struct Children;

    impl<'de> Visitor<'de> for Children {
        type Value = Vec<Child>;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("an array of children")
        }

        fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
            let mut items = Vec::new();
            while let Some(Hybrid(child)) = seq.next_element()? {
                items.push(child);
            }
            Ok(items)
        }
    }

    d.deserialize_seq(Children)
}

impl From<Hybrid<Root>> for Root {
    fn from(value: Hybrid<Root>) -> Self {
        value.0
    }
}

pub(super) fn decode(data: &[u8]) -> Option<Output<Root>> {
    try_drain(data, |d| d.next_deserialized::<Hybrid<Root>>().ok())
}
