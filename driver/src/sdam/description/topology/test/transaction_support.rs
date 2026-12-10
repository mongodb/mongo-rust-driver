use std::time::Duration;

use crate::{
    hello::{HelloCommandResponse, HelloReply},
    options::{ClientOptions, ServerAddress},
    sdam::{ServerDescription, TopologyDescription, TransactionSupportStatus},
};

fn address() -> ServerAddress {
    ServerAddress::Tcp {
        host: "localhost".to_string(),
        port: Some(27017),
    }
}

fn base_hello_response() -> HelloCommandResponse {
    HelloCommandResponse {
        logical_session_timeout_minutes: Some(30),
        ..Default::default()
    }
}

fn server_description(response: HelloCommandResponse) -> ServerDescription {
    let reply = HelloReply {
        server_address: address(),
        command_response: response,
        raw_command_response: Default::default(),
        cluster_time: None,
    };
    ServerDescription::new_from_hello_reply(address(), reply, Duration::from_millis(10))
}

/// The transaction support status of a topology after it receives an update from the given server.
fn status_after(description: ServerDescription) -> TransactionSupportStatus {
    let options = ClientOptions {
        hosts: vec![address()],
        ..Default::default()
    };
    let mut topology = TopologyDescription::default();
    topology.initialize(&options);
    topology.update(description).unwrap();
    topology.transaction_support_status()
}

#[test]
fn standalone_is_unsupported() {
    let response = base_hello_response();
    assert_eq!(
        status_after(server_description(response)),
        TransactionSupportStatus::Unsupported
    );
}

#[test]
fn replica_set_primary_is_supported() {
    let response = HelloCommandResponse {
        set_name: Some("rs0".to_string()),
        is_writable_primary: Some(true),
        ..base_hello_response()
    };
    assert_eq!(
        status_after(server_description(response)),
        TransactionSupportStatus::Supported
    );
}

#[test]
fn sessions_not_supported_is_unsupported() {
    let response = HelloCommandResponse {
        set_name: Some("rs0".to_string()),
        is_writable_primary: Some(true),
        logical_session_timeout_minutes: None,
        ..base_hello_response()
    };
    assert_eq!(
        status_after(server_description(response)),
        TransactionSupportStatus::Unsupported
    );
}

#[test]
fn unknown_server_leaves_status_undetermined() {
    assert_eq!(
        status_after(ServerDescription::new(&address())),
        TransactionSupportStatus::Undetermined
    );
}
