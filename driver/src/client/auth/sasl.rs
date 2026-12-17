use serde::Deserialize;

use crate::{
    bson::{
        deserialize_from_slice,
        raw::cstr,
        rawdoc,
        spec::BinarySubtype,
        Binary,
        Bson,
        RawBson,
        RawDocument,
    },
    bson_util,
    client::{auth::AuthMechanism, options::ServerApi},
    cmap::Command,
    error::{Error, Result},
    operation::{CommandErrorBody, CommandResponse},
};

/// Encapsulates the command building of a `saslStart` command.
pub(super) struct SaslStart {
    source: String,
    mechanism: AuthMechanism,
    payload: Vec<u8>,
    server_api: Option<ServerApi>,
}

impl SaslStart {
    pub(super) fn new(
        source: String,
        mechanism: AuthMechanism,
        payload: Vec<u8>,
        server_api: Option<ServerApi>,
    ) -> Self {
        Self {
            source,
            mechanism,
            payload,
            server_api,
        }
    }

    pub(super) fn into_command(self) -> Result<Command> {
        let mut body = rawdoc! {
            "saslStart": 1,
            "mechanism": self.mechanism.as_str(),
            "payload": Binary { subtype: BinarySubtype::Generic, bytes: self.payload },
        };
        if self.mechanism == AuthMechanism::ScramSha1
            || self.mechanism == AuthMechanism::ScramSha256
        {
            body.append(cstr!("options"), rawdoc! { "skipEmptyExchange": true });
        }

        let mut command = Command::new_raw("saslStart", self.source, body);
        if let Some(server_api) = self.server_api {
            command.set_server_api(&server_api);
        }

        Ok(command)
    }
}

/// Encapsulates the command building of a `saslContinue` command.
pub(super) struct SaslContinue {
    source: String,
    conversation_id: Bson,
    payload: Vec<u8>,
    server_api: Option<ServerApi>,
}

impl SaslContinue {
    pub(super) fn new(
        source: String,
        conversation_id: Bson,
        payload: Vec<u8>,
        server_api: Option<ServerApi>,
    ) -> Self {
        Self {
            source,
            conversation_id,
            payload,
            server_api,
        }
    }

    pub(super) fn into_command(self) -> Command {
        // Unwrap safety: the Bson -> RawBson conversion is actually infallible
        let raw_id: RawBson = self.conversation_id.try_into().unwrap();
        let body = rawdoc! {
            "saslContinue": 1,
            "conversationId": raw_id,
            "payload": Binary { subtype: BinarySubtype::Generic, bytes: self.payload },
        };

        let mut command = Command::new_raw("saslContinue", self.source, body);
        if let Some(server_api) = self.server_api {
            command.set_server_api(&server_api);
        }

        command
    }
}

/// Validates that a `saslStart` or `saslContinue` command response is successful.
fn validate_command_success(auth_mechanism: &str, response: &RawDocument) -> Result<()> {
    let ok = match response
        .get("ok")
        .map_err(|_| Error::invalid_authentication_response(auth_mechanism))?
    {
        Some(ok) => ok,
        None => return Ok(()),
    };

    match bson_util::get_int_raw(ok) {
        Some(1) => Ok(()),
        Some(_) => {
            let source =
                deserialize_from_slice::<CommandResponse<CommandErrorBody>>(response.as_bytes())
                    .map(|cmd_resp| cmd_resp.body.into())
                    .ok();
            Err(Error::authentication_error(
                auth_mechanism,
                response
                    .get_str("errmsg")
                    .unwrap_or("Authentication failure"),
            )
            .with_source(source))
        }
        _ => Err(Error::invalid_authentication_response(auth_mechanism)),
    }
}

/// Encapsulates the parsing of the response to a `saslStart` or `saslContinue` command.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SaslResponse {
    pub(super) conversation_id: Bson,
    pub(super) done: bool,
    #[serde(deserialize_with = "deserialize_generic_binary")]
    pub(super) payload: Vec<u8>,
}

/// Deserializes a BSON binary value into its bytes.
fn deserialize_generic_binary<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let binary = Binary::deserialize(deserializer)?;
    if binary.subtype != BinarySubtype::Generic {
        return Err(serde::de::Error::custom("expected generic binary subtype"));
    }
    Ok(binary.bytes)
}

impl SaslResponse {
    pub(super) fn parse(auth_mechanism: &str, response: &RawDocument) -> Result<Self> {
        validate_command_success(auth_mechanism, response)?;

        deserialize_from_slice(response.as_bytes())
            .map_err(|_| Error::invalid_authentication_response(auth_mechanism))
    }
}
