use crate::{
    bson::{doc, Document},
    options::{AuthMechanism, ClientOptions, Credential},
    test::get_var,
    Client,
};

fn uri_str() -> String {
    let username = get_var("SASL_USER");
    let password = get_var("SASL_PASS");
    let host = get_var("SASL_HOST");
    format!("mongodb://{username}:{password}@{host}/?authMechanism=PLAIN&authSource=%24external")
}

#[tokio::test]
async fn plain_auth() {
    let client = Client::with_uri_str(uri_str()).await.unwrap();
    client
        .database("ldap")
        .collection::<Document>("test")
        .find(doc! {})
        .await
        .unwrap();
}

#[tokio::test]
async fn plain_auth_username_with_null_byte_rejected() {
    let credential = Credential::builder()
        .username("user\0name".to_string())
        .password("password".to_string())
        .mechanism(AuthMechanism::Plain)
        .build();
    let mut options = ClientOptions::parse(uri_str()).await.unwrap();
    options.credential = Some(credential);
    let client = Client::with_options(options).unwrap();
    let error = client
        .database("db")
        .run_command(doc! { "ping": 1 })
        .await
        .unwrap_err();
    assert!(error.is_invalid_argument());
    assert!(error
        .message()
        .unwrap()
        .contains("cannot contain NUL characters"));
}

#[tokio::test]
async fn plain_auth_password_with_null_byte_rejected() {
    let credential = Credential::builder()
        .username("username".to_string())
        .password("pass\0word".to_string())
        .mechanism(AuthMechanism::Plain)
        .build();
    let mut options = ClientOptions::parse(uri_str()).await.unwrap();
    options.credential = Some(credential);
    let client = Client::with_options(options).unwrap();
    let error = client
        .database("db")
        .run_command(doc! { "ping": 1 })
        .await
        .unwrap_err();
    assert!(error.is_invalid_argument());
    assert!(error
        .message()
        .unwrap()
        .contains("cannot contain NUL characters"));
}
