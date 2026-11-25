//! Tests for the field dispatch done by the `InternalSerialize` and `InternalDeserialize` derives.

use std::time::Duration;

use mongodb_internal_macros::{InternalDeserialize, InternalSerialize};
use serde::{Serialize, Serializer};

use crate::{
    bson::{doc, Bson, Document},
    bson_compat::{deserialize_from_document, serialize_to_document},
    serde_util::{Internal, InternalSerialize},
};

/// Only has internal impls, so fields of this type only compile if they dispatch to them.
#[derive(Clone, Debug, PartialEq, InternalSerialize, InternalDeserialize)]
#[serde(rename_all = "camelCase")]
enum Level {
    Low,
    VeryHigh,
}

/// Serializes differently through each impl, to check which one is used.
#[derive(Debug, Default)]
struct Both;

impl Serialize for Both {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str("serde")
    }
}

impl InternalSerialize for Both {
    fn serialize_internal<S: Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str("internal")
    }
}

#[derive(Debug, Default, PartialEq, InternalSerialize, InternalDeserialize)]
#[serde(rename_all = "camelCase")]
struct Inner {
    level: Option<Level>,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Default, PartialEq, InternalSerialize, InternalDeserialize)]
#[serde(rename_all = "camelCase")]
struct Outer {
    level: Option<Level>,
    required_level: Option<Level>,
    levels: Vec<Level>,
    count: Option<u32>,
    #[serde(default, with = "crate::serde_util::duration_option_as_int_seconds")]
    max_time: Option<Duration>,
    inner: Option<Inner>,
}

#[test]
fn dispatches_to_internal_impls() {
    let outer = Outer {
        level: Some(Level::VeryHigh),
        required_level: None,
        levels: vec![Level::Low, Level::VeryHigh],
        count: Some(3),
        max_time: Some(Duration::from_secs(5)),
        inner: Some(Inner {
            level: Some(Level::Low),
        }),
    };
    let doc = serialize_to_document(&Internal(&outer)).unwrap();
    assert_eq!(
        doc,
        doc! {
            "level": "veryHigh",
            "levels": ["low", "veryHigh"],
            "count": 3i64,
            "maxTime": 5,
            "inner": { "level": "low" },
        }
    );
    let round_trip: Internal<Outer> = deserialize_from_document(doc).unwrap();
    assert_eq!(round_trip.0, outer);
}

#[test]
fn missing_and_null_options_deserialize_to_none() {
    let outer: Internal<Outer> = deserialize_from_document(doc! {
        "requiredLevel": Bson::Null,
        "levels": [],
    })
    .unwrap();
    assert_eq!(outer.0, Outer::default());
}

#[test]
#[allow(unused_parens)]
fn qualified_options_deserialize_to_none() {
    #[derive(Debug, PartialEq, InternalDeserialize)]
    struct Qualified {
        std: std::option::Option<Level>,
        rooted: ::std::option::Option<Level>,
        core: core::option::Option<Level>,
        parenthesized: (Option<Level>),
    }

    let value: Internal<Qualified> = deserialize_from_document(doc! {}).unwrap();
    assert_eq!(
        value.0,
        Qualified {
            std: None,
            rooted: None,
            core: None,
            parenthesized: None,
        }
    );
}

#[test]
fn undetected_options_need_explicit_default() {
    type MaybeLevel = Option<Level>;

    #[derive(Debug, PartialEq, InternalDeserialize)]
    struct Aliased {
        #[serde(default)]
        level: MaybeLevel,
    }

    let value: Internal<Aliased> = deserialize_from_document(doc! {}).unwrap();
    assert_eq!(value.0, Aliased { level: None });

    mod other {
        use serde::Deserialize;

        /// Not `std::option::Option`, so fields of this type aren't given a default. That would
        /// fail to compile, as it doesn't implement `Default`.
        #[derive(Debug, Deserialize)]
        pub(super) struct Option;
    }

    #[derive(Debug, InternalDeserialize)]
    #[allow(dead_code)]
    struct NotStd {
        value: other::Option,
    }

    let Err(error) = deserialize_from_document::<Internal<NotStd>>(doc! {}) else {
        panic!("missing field should be an error");
    };
    assert!(
        error.to_string().contains("missing field `value`"),
        "{error}"
    );
}

#[test]
fn prefers_internal_impl() {
    #[derive(InternalSerialize)]
    struct HasBoth {
        both: Both,
        maybe_both: Option<Both>,
    }

    let doc = serialize_to_document(&Internal(HasBoth {
        both: Both,
        maybe_both: Some(Both),
    }))
    .unwrap();
    assert_eq!(doc, doc! { "both": "internal", "maybe_both": "internal" });
}

#[test]
fn keeps_explicit_attributes() {
    #[derive(InternalSerialize)]
    struct Explicit {
        #[serde(serialize_with = "serialize_as_serde")]
        both: Both,
    }

    fn serialize_as_serde<S: Serializer>(
        value: &Both,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        value.serialize(serializer)
    }

    let doc = serialize_to_document(&Internal(Explicit { both: Both })).unwrap();
    assert_eq!(doc, doc! { "both": "serde" });
}

#[test]
fn container_default_fills_missing_fields() {
    #[derive(Debug, PartialEq, InternalDeserialize)]
    #[serde(default)]
    struct WithDefault {
        level: Option<Level>,
        count: Option<u32>,
    }

    impl Default for WithDefault {
        fn default() -> Self {
            Self {
                level: Some(Level::VeryHigh),
                count: Some(1),
            }
        }
    }

    let value: Internal<WithDefault> = deserialize_from_document(doc! {}).unwrap();
    assert_eq!(value.0, WithDefault::default());
}

#[test]
fn flattened_fields() {
    #[derive(Debug, PartialEq, InternalSerialize, InternalDeserialize)]
    struct Flattened {
        name: String,
        #[serde(flatten)]
        inner: Option<Inner>,
    }

    let value = Flattened {
        name: "a".to_string(),
        inner: Some(Inner {
            level: Some(Level::Low),
        }),
    };
    let doc = serialize_to_document(&Internal(&value)).unwrap();
    assert_eq!(doc, doc! { "name": "a", "level": "low" });
    let round_trip: Internal<Flattened> = deserialize_from_document(doc).unwrap();
    assert_eq!(round_trip.0, value);
}

#[test]
fn enum_variants() {
    #[derive(Debug, PartialEq, InternalSerialize, InternalDeserialize)]
    #[serde(rename_all = "camelCase")]
    enum Choice {
        Tuple(Level),
        Struct {
            level: Option<Level>,
            count: u32,
        },
        #[serde(skip)]
        Skipped(Level),
    }

    for (value, expected) in [
        (Choice::Tuple(Level::Low), doc! { "tuple": "low" }),
        (
            Choice::Struct {
                level: Some(Level::VeryHigh),
                count: 2,
            },
            doc! { "struct": { "level": "veryHigh", "count": 2i64 } },
        ),
    ] {
        let doc = serialize_to_document(&Internal(&value)).unwrap();
        assert_eq!(doc, expected);
        let round_trip: Internal<Choice> = deserialize_from_document(doc).unwrap();
        assert_eq!(round_trip.0, value);
    }
}

#[test]
fn borrowed_fields() {
    #[derive(InternalSerialize)]
    struct Borrowed<'a> {
        name: &'a str,
        level: &'a Level,
    }

    let name = "b".to_string();
    let doc = serialize_to_document(&Internal(Borrowed {
        name: &name,
        level: &Level::VeryHigh,
    }))
    .unwrap();
    assert_eq!(doc, doc! { "name": "b", "level": "veryHigh" });
}

#[test]
fn generic_fields_use_serde() {
    #[derive(InternalSerialize, InternalDeserialize)]
    struct Generic<T> {
        value: T,
        level: Level,
    }

    let doc = serialize_to_document(&Internal(Generic {
        value: Both,
        level: Level::Low,
    }))
    .unwrap();
    assert_eq!(doc, doc! { "value": "serde", "level": "low" });
    let value: Internal<Generic<Document>> =
        deserialize_from_document(doc! { "value": { "x": 1 }, "level": "low" }).unwrap();
    assert_eq!(value.0.value, doc! { "x": 1 });
}
