use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    bson::{doc, spec::BinarySubtype, Binary, Bson, Document, RawDocumentBuf},
    bson_util::get_u64,
    error::{Error, Result},
    serde_util,
};

/// Serialization functionality for driver types whose `Serialize` impls are not part of the public
/// API. Use `#[derive(InternalSerialize)]` to implement.
#[allow(dead_code)]
pub(crate) trait InternalSerialize {
    fn serialize_internal<S: Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error>;
}

impl<T: InternalSerialize + ?Sized> InternalSerialize for &T {
    fn serialize_internal<S: Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        (**self).serialize_internal(serializer)
    }
}

impl<T: InternalSerialize> InternalSerialize for Option<T> {
    fn serialize_internal<S: Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Some(value) => serializer.serialize_some(&Internal(value)),
            None => serializer.serialize_none(),
        }
    }
}

impl<T: InternalSerialize> InternalSerialize for Vec<T> {
    fn serialize_internal<S: Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter().map(Internal))
    }
}

/// Deserialization functionality for driver types whose `Deserialize` impls are not part of the
/// public API. Use `#[derive(InternalDeserialize)]` to implement.
#[allow(dead_code)]
pub(crate) trait InternalDeserialize<'de>: Sized {
    fn deserialize_internal<D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error>;
}

impl<'de, T: InternalDeserialize<'de>> InternalDeserialize<'de> for Option<T> {
    fn deserialize_internal<D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Ok(Option::<Internal<T>>::deserialize(deserializer)?.map(|value| value.0))
    }
}

impl<'de, T: InternalDeserialize<'de>> InternalDeserialize<'de> for Vec<T> {
    fn deserialize_internal<D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Ok(Vec::<Internal<T>>::deserialize(deserializer)?
            .into_iter()
            .map(|value| value.0)
            .collect())
    }
}

/// Wrapper type to use a type that implements `InternalSerialize` or `InternalDeserialize` in APIs
/// that expect `Serialize` or `Deserialize`.
#[allow(dead_code)]
pub(crate) struct Internal<T>(pub(crate) T);

impl<T: InternalSerialize> Serialize for Internal<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize_internal(serializer)
    }
}

impl<'de, T: InternalDeserialize<'de>> Deserialize<'de> for Internal<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        T::deserialize_internal(deserializer).map(Internal)
    }
}

/// For use with `#[serde(with = "...")]` on fields whose types implement both `InternalSerialize`
/// and `InternalDeserialize`. Fields that only need one direction can use `serialize` with
/// `serialize_with` or `deserialize` with `deserialize_with`.
#[allow(dead_code)]
pub(crate) mod internal {
    use serde::{Deserializer, Serializer};

    use super::{InternalDeserialize, InternalSerialize};

    pub(crate) fn serialize<T, S>(value: &T, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        T: InternalSerialize + ?Sized,
        S: Serializer,
    {
        value.serialize_internal(serializer)
    }

    pub(crate) fn deserialize<'de, T, D>(deserializer: D) -> std::result::Result<T, D::Error>
    where
        T: InternalDeserialize<'de>,
        D: Deserializer<'de>,
    {
        T::deserialize_internal(deserializer)
    }
}

/// Support for dispatching to either an internal serde implementation or a standard serde
/// implementation. If a type implements both traits, the internal implementation wins.
#[allow(dead_code)]
pub(crate) mod dispatch {
    use std::marker::PhantomData;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{InternalDeserialize, InternalSerialize};

    pub(crate) struct Wrap<'a, T: ?Sized>(pub(crate) &'a T);

    pub(crate) trait ViaInternalSer {
        fn dispatch_serialize<S: Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error>;
    }

    impl<T: InternalSerialize + ?Sized> ViaInternalSer for Wrap<'_, T> {
        fn dispatch_serialize<S: Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            self.0.serialize_internal(serializer)
        }
    }

    pub(crate) trait ViaSerdeSer {
        fn dispatch_serialize<S: Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error>;
    }

    impl<T: Serialize + ?Sized> ViaSerdeSer for &Wrap<'_, T> {
        fn dispatch_serialize<S: Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            self.0.serialize(serializer)
        }
    }

    pub(crate) struct Marker<T>(PhantomData<fn() -> T>);

    impl<T> Marker<T> {
        pub(crate) fn new() -> Self {
            Self(PhantomData)
        }
    }

    pub(crate) trait ViaInternalDe<'de, T> {
        fn dispatch_deserialize<D: Deserializer<'de>>(
            &self,
            deserializer: D,
        ) -> std::result::Result<T, D::Error>;
    }

    impl<'de, T: InternalDeserialize<'de>> ViaInternalDe<'de, T> for Marker<T> {
        fn dispatch_deserialize<D: Deserializer<'de>>(
            &self,
            deserializer: D,
        ) -> std::result::Result<T, D::Error> {
            T::deserialize_internal(deserializer)
        }
    }

    pub(crate) trait ViaSerdeDe<'de, T> {
        fn dispatch_deserialize<D: Deserializer<'de>>(
            &self,
            deserializer: D,
        ) -> std::result::Result<T, D::Error>;
    }

    impl<'de, T: Deserialize<'de>> ViaSerdeDe<'de, T> for &Marker<T> {
        fn dispatch_deserialize<D: Deserializer<'de>>(
            &self,
            deserializer: D,
        ) -> std::result::Result<T, D::Error> {
            T::deserialize(deserializer)
        }
    }
}

/// Deserializes from a value into a optional `Document` without parsing extended JSON values. This
/// is useful when representing invalid extended JSON, e.g. `{ "$numberLong": "string" }`.
pub(crate) fn deserialize_document_bypass_extjson<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Document>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Option::<RawDocumentBuf>::deserialize(deserializer)?;
    raw.map(|doc| Document::try_from(doc).map_err(serde::de::Error::custom))
        .transpose()
}

pub(crate) mod duration_option_as_int_seconds {
    use super::*;

    pub(crate) fn serialize<S: Serializer>(
        val: &Option<Duration>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match val {
            Some(duration) if duration.as_secs() > i32::MAX as u64 => serializer.serialize_i64(
                duration
                    .as_secs()
                    .try_into()
                    .map_err(serde::ser::Error::custom)?,
            ),
            #[allow(clippy::cast_possible_truncation)]
            Some(duration) => serializer.serialize_i32(duration.as_secs() as i32),
            None => serializer.serialize_none(),
        }
    }

    pub(crate) fn deserialize<'de, D>(
        deserializer: D,
    ) -> std::result::Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis = Option::<u64>::deserialize(deserializer)?;
        Ok(millis.map(Duration::from_secs))
    }
}

pub(crate) fn serialize_duration_option_as_int_millis<S: Serializer>(
    val: &Option<Duration>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match val {
        Some(duration) if duration.as_millis() > i32::MAX as u128 => serializer.serialize_i64(
            duration
                .as_millis()
                .try_into()
                .map_err(serde::ser::Error::custom)?,
        ),
        #[allow(clippy::cast_possible_truncation)]
        Some(duration) => serializer.serialize_i32(duration.as_millis() as i32),
        None => serializer.serialize_none(),
    }
}

pub(crate) fn deserialize_duration_option_from_u64_millis<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Duration>, D::Error>
where
    D: Deserializer<'de>,
{
    let millis = Option::<u64>::deserialize(deserializer)?;
    Ok(millis.map(Duration::from_millis))
}

#[allow(clippy::trivially_copy_pass_by_ref)]
pub(crate) fn serialize_u32_option_as_i32<S: Serializer>(
    val: &Option<u32>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match val {
        Some(val) => serde_util::serialize_u32_as_i32(val, serializer),
        None => serializer.serialize_none(),
    }
}

#[allow(clippy::trivially_copy_pass_by_ref)]
pub(crate) fn serialize_u32_option_as_batch_size<S: Serializer>(
    val: &Option<u32>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match val {
        #[allow(clippy::cast_possible_wrap)]
        Some(val) if *val <= i32::MAX as u32 => (doc! {
            "batchSize": (*val as i32)
        })
        .serialize(serializer),
        None => Document::new().serialize(serializer),
        _ => Err(serde::ser::Error::custom(
            "batch size must be able to fit into a signed 32-bit integer",
        )),
    }
}

pub(crate) fn serialize_u64_option_as_i64<S: Serializer>(
    val: &Option<u64>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match val {
        Some(v) => serde_util::serialize_u64_as_i64(v, serializer),
        None => serializer.serialize_none(),
    }
}

pub(crate) fn deserialize_u64_from_bson_number<'de, D>(
    deserializer: D,
) -> std::result::Result<u64, D::Error>
where
    D: Deserializer<'de>,
{
    let bson = Bson::deserialize(deserializer)?;
    get_u64(&bson)
        .ok_or_else(|| serde::de::Error::custom(format!("could not deserialize u64 from {bson:?}")))
}

pub(crate) fn deserialize_option_u64_from_bson_number<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<Bson>::deserialize(deserializer)?
        .map(|bson| {
            get_u64(&bson).ok_or_else(|| {
                serde::de::Error::custom(format!("could not deserialize u64 from {bson:?}"))
            })
        })
        .transpose()
}

pub(crate) fn deserialize_generic_binary<'de, D>(
    deserializer: D,
) -> std::result::Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let bson = Binary::deserialize(deserializer)?;
    if bson.subtype != BinarySubtype::Generic {
        return Err(serde::de::Error::custom("expected generic binary subtype"));
    }
    Ok(bson.bytes)
}

pub(crate) fn serialize_error_as_string<S: Serializer>(
    val: &Error,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&val.to_string())
}

pub(crate) fn serialize_result_error_as_string<S: Serializer, T: Serialize>(
    val: &Result<T>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    val.as_ref()
        .map_err(|e| e.to_string())
        .serialize(serializer)
}

#[cfg(test)]
pub(crate) fn deserialize_nonempty_vec<'de, D, T>(
    deserializer: D,
) -> std::result::Result<Option<Vec<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    let vec: Vec<T> = Vec::deserialize(deserializer)?;
    if vec.is_empty() {
        return Err(serde::de::Error::custom(format!(
            "list provided for {} cannot be empty",
            std::any::type_name::<T>()
        )));
    }
    Ok(Some(vec))
}

#[cfg(test)]
pub(crate) fn serialize_indexed_map<S: Serializer, T: Serialize>(
    map: &std::collections::HashMap<usize, T>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let string_map: std::collections::BTreeMap<_, _> = map
        .iter()
        .map(|(index, result)| (index.to_string(), result))
        .collect();
    string_map.serialize(serializer)
}

#[cfg(test)]
pub(crate) fn deserialize_indexed_map<'de, D, T>(
    deserializer: D,
) -> std::result::Result<Option<std::collections::HashMap<usize, T>>, D::Error>
where
    D: Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    use std::{collections::HashMap, str::FromStr};

    let string_map: HashMap<String, T> = HashMap::deserialize(deserializer)?;
    Ok(Some(string_map.into_iter().try_fold(
        HashMap::new(),
        |mut map, (index, t)| {
            let index = usize::from_str(&index).map_err(serde::de::Error::custom)?;
            map.insert(index, t);
            Ok(map)
        },
    )?))
}

pub(crate) fn serialize_bool_or_true<S: Serializer>(
    val: &Option<bool>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let val = val.unwrap_or(true);
    serializer.serialize_bool(val)
}

pub(crate) fn serialize_u32_as_i32<S: Serializer>(
    n: &u32,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match i32::try_from(*n) {
        Ok(n) => n.serialize(serializer),
        Err(_) => Err(serde::ser::Error::custom(format!(
            "cannot serialize u32 {n} as i32"
        ))),
    }
}

pub(crate) fn serialize_u64_as_i64<S: Serializer>(
    n: &u64,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match i64::try_from(*n) {
        Ok(n) => n.serialize(serializer),
        Err(_) => Err(serde::ser::Error::custom(format!(
            "cannot serialize u64 {n} as i64"
        ))),
    }
}
