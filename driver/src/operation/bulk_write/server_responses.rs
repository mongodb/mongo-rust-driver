use serde::{de::Error, Deserialize, Deserializer};

use crate::{
    bson::{deserialize_from_slice, Bson, RawDocumentBuf},
    error::WriteError,
};

/// The summary information contained within the top-level response to the bulkWrite command.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SummaryInfo {
    pub(super) n_errors: i64,
    pub(super) n_inserted: i64,
    pub(super) n_matched: i64,
    pub(super) n_modified: i64,
    pub(super) n_upserted: i64,
    pub(super) n_deleted: i64,
}

/// The response for a single operation within the results cursor.
#[derive(Debug)]
pub(super) struct SingleOperationResponse {
    pub(super) index: usize,
    pub(super) result: SingleOperationResult,
}

/// The outcome of a single operation within the results cursor.
#[derive(Debug)]
pub(super) enum SingleOperationResult {
    Error(WriteError),
    Success {
        n: u64,
        n_modified: Option<u64>,
        upserted: Option<UpsertedId>,
    },
}

// The `ok` field decides between the two outcomes. An untagged enum would try them in turn, and
// would report an error that it cannot deserialize as a success.
impl<'de> Deserialize<'de> for SingleOperationResponse {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Body {
            ok: f64,
            #[serde(rename = "idx")]
            index: usize,
            n: Option<u64>,
            n_modified: Option<u64>,
            upserted: Option<UpsertedId>,
        }

        let raw = RawDocumentBuf::deserialize(deserializer)?;
        let body: Body = deserialize_from_slice(raw.as_bytes()).map_err(D::Error::custom)?;
        let result = if body.ok == 1.0 {
            SingleOperationResult::Success {
                n: body.n.ok_or_else(|| D::Error::missing_field("n"))?,
                n_modified: body.n_modified,
                upserted: body.upserted,
            }
        } else {
            SingleOperationResult::Error(
                deserialize_from_slice(raw.as_bytes()).map_err(D::Error::custom)?,
            )
        };
        Ok(Self {
            index: body.index,
            result,
        })
    }
}

/// The structure of the inserted ID for an upserted document.
#[derive(Debug, Deserialize)]
pub(super) struct UpsertedId {
    #[serde(rename = "_id")]
    pub(super) id: Bson,
}

#[cfg(test)]
mod test {
    use super::{SingleOperationResponse, SingleOperationResult};
    use crate::{
        bson::{
            deserialize_from_slice,
            doc,
            spec::BinarySubtype,
            Binary,
            Bson,
            DateTime,
            Document,
        },
        error::Result,
    };

    fn read(response: &Document) -> Result<SingleOperationResponse> {
        let mut bytes = Vec::new();
        response.to_writer(&mut bytes)?;
        Ok(deserialize_from_slice(&bytes)?)
    }

    #[test]
    fn error_keeps_details_of_any_type() {
        for value in [
            Bson::Binary(Binary {
                subtype: BinarySubtype::Uuid,
                bytes: vec![1; 16],
            }),
            Bson::DateTime(DateTime::from_millis(1)),
            Bson::Int32(1),
            // not valid extended JSON
            Bson::Document(doc! { "$numberLong": Bson::Null }),
        ] {
            let details = doc! { "failingDocumentId": value };
            let response = read(&doc! {
                "ok": 0.0,
                "idx": 3,
                "code": 121,
                "errmsg": "Document failed validation",
                "errInfo": details.clone(),
                "n": 0,
                "nModified": 0,
            })
            .unwrap();
            assert_eq!(response.index, 3);
            let SingleOperationResult::Error(error) = response.result else {
                panic!("expected an error for {details}, got {:?}", response.result);
            };
            assert_eq!(error.code, 121);
            assert_eq!(error.details, Some(details));
        }
    }

    #[test]
    fn success() {
        let response = read(&doc! {
            "ok": 1.0,
            "idx": 2,
            "n": 1,
            "nModified": 0,
            "upserted": { "_id": 5 },
        })
        .unwrap();
        assert_eq!(response.index, 2);
        let SingleOperationResult::Success {
            n,
            n_modified,
            upserted,
        } = response.result
        else {
            panic!("expected a success, got {:?}", response.result);
        };
        assert_eq!(n, 1);
        assert_eq!(n_modified, Some(0));
        assert_eq!(upserted.unwrap().id, Bson::Int32(5));
    }

    #[test]
    fn unreadable_response_is_never_a_success() {
        for response in [
            // an error with details that are not a document
            doc! { "ok": 0.0, "idx": 0, "code": 121, "errmsg": "", "errInfo": 1, "n": 0 },
            // a failure without a code
            doc! { "ok": 0.0, "idx": 0, "n": 0 },
            // no outcome
            doc! { "idx": 0, "n": 1 },
            // a success without its count
            doc! { "ok": 1.0, "idx": 0 },
        ] {
            assert!(read(&response).is_err(), "read a result from {response}");
        }
    }
}
