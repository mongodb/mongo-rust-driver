use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::{
    bson::{doc, Document},
    client::session::TransactionCallbackError,
    error::{
        Error,
        ErrorKind,
        Result,
        TRANSIENT_TRANSACTION_ERROR,
        UNKNOWN_TRANSACTION_COMMIT_RESULT,
    },
    options::{CollectionOptions, WriteConcern},
    test::{
        get_client_options,
        log_uncaptured,
        spec::unified_runner::run_unified_tests,
        topology_is_sharded,
        topology_is_standalone,
        transactions_supported,
        util::fail_point::{FailPoint, FailPointMode},
    },
    Client,
    Collection,
};

// TODO RUST-902: Reduce transactionLifetimeLimitSeconds.
#[tokio::test(flavor = "multi_thread")]
async fn run_unified_base_api() {
    run_unified_tests(&["transactions", "unified"])
        // TODO RUST-1656: unskip these files
        .skip_files(&["retryable-abort-handshake.json", "retryable-commit-handshake.json"])
        // The driver doesn't support socketTimeoutMS
        .skip_tests(&["add RetryableWriteError and UnknownTransactionCommitResult labels to connection errors"])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_unified_convenient_api() {
    run_unified_tests(&["transactions-convenient-api", "unified"]).await;
}

// This test checks that deserializing an operation correctly still retrieves the recovery token.
#[tokio::test(flavor = "multi_thread")]
async fn deserialize_recovery_token() {
    if !topology_is_sharded().await {
        log_uncaptured("skipping deserialize_recovery_token due to test topology");
        return;
    }

    #[derive(Debug, Serialize)]
    struct A {
        num: i32,
    }

    #[derive(Debug, Deserialize)]
    struct B {
        _str: String,
    }

    let client = Client::for_test().await;

    let mut session = client.start_session().await.unwrap();

    // Insert a document with schema A.
    client
        .database("deserialize_recovery_token")
        .collection::<Document>("deserialize_recovery_token")
        .drop()
        .await
        .unwrap();
    client
        .database("deserialize_recovery_token")
        .create_collection("deserialize_recovery_token")
        .await
        .unwrap();
    let coll = client
        .database("deserialize_recovery_token")
        .collection("deserialize_recovery_token");
    coll.insert_one(A { num: 4 }).await.unwrap();

    // Attempt to execute Find on a document with schema B.
    let coll: Collection<B> = client
        .database("deserialize_recovery_token")
        .collection("deserialize_recovery_token");
    session.start_transaction().await.unwrap();
    assert!(session.transaction.recovery_token.is_none());
    let result = coll.find_one(doc! {}).session(&mut session).await;
    assert!(result.is_err()); // Assert that the deserialization failed.

    // Nevertheless, the recovery token should have been retrieved from the ok: 1 response.
    assert!(session.transaction.recovery_token.is_some());

    session.abort_transaction().await.unwrap();
}

#[tokio::test]
async fn start_transaction_standalone_unsupported() {
    if !topology_is_standalone().await {
        log_uncaptured("skipping start_transaction_standalone_unsupported: not standalone");
        return;
    }

    let client = Client::for_test().await;
    let mut session = client.start_session().await.unwrap();
    let err = session.start_transaction().await.unwrap_err();
    assert!(matches!(err.kind.as_ref(), ErrorKind::Transaction { .. }));
    assert!(
        err.message().is_some_and(|m| m.contains("replica set")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn convenient_api_custom_error() {
    if !transactions_supported().await {
        log_uncaptured("Skipping convenient_api_custom_error: no transaction support.");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    struct MyErr;
    let result: Result<()> = session
        .start_transaction()
        .and_run2(async move |session| {
            coll.find_one(doc! {}).session(session).await?;
            Err(Error::custom(MyErr))
        })
        .await;

    assert!(result.is_err());
    assert!(result.unwrap_err().get_custom::<MyErr>().is_some());

    let events = client.events.get_all_command_started_events();
    let commands: Vec<_> = events.iter().map(|ev| &ev.command_name).collect();
    assert_eq!(&["find", "abortTransaction"], &commands[..]);
}

#[tokio::test]
async fn convenient_api_custom_error_type() {
    if !transactions_supported().await {
        log_uncaptured("Skipping convenient_api_custom_error_type: no transaction support.");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    enum MyErr {
        Own,
        Mongo(Error),
    }

    impl From<Error> for MyErr {
        fn from(e: Error) -> Self {
            Self::Mongo(e)
        }
    }

    impl TransactionCallbackError for MyErr {
        fn as_mongo_error(&self) -> Option<&Error> {
            if let MyErr::Mongo(e) = self {
                Some(e)
            } else {
                None
            }
        }
    }

    let result: std::result::Result<(), MyErr> = session
        .start_transaction()
        .and_run2(async move |session| {
            coll.find_one(doc! {}).session(session).await?;
            Err(MyErr::Own)
        })
        .await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), MyErr::Own));

    let events = client.events.get_all_command_started_events();
    let commands: Vec<_> = events.iter().map(|ev| &ev.command_name).collect();
    assert_eq!(&["find", "abortTransaction"], &commands[..]);
}

#[tokio::test]
async fn convenient_api_returned_value() {
    if !transactions_supported().await {
        log_uncaptured("Skipping convenient_api_returned_value: no transaction support.");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    let value = session
        .start_transaction()
        .and_run2(async move |session| -> Result<i32> {
            coll.find_one(doc! {}).session(session).await?;
            Ok(42)
        })
        .await
        .unwrap();

    assert_eq!(42, value);
}

fn error_is_convenient_api_timeout(error: &Error) -> bool {
    matches!(error.kind.as_ref(), ErrorKind::Transaction { .. })
        && error
            .message()
            .is_some_and(|m| m.contains("exceeded maximum time"))
}

#[tokio::test]
async fn convenient_api_retry_timeout_callback() {
    if !transactions_supported().await {
        log_uncaptured("Skipping convenient_api_retry_timeout_callback: no transaction support.");
        return;
    }

    let client = Client::for_test().monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    session.convenient_transaction_timeout = Some(Duration::ZERO);
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    let result: Result<()> = session
        .start_transaction()
        .and_run2(async move |session| {
            coll.find_one(doc! {}).session(session).await?;
            let mut err = Error::custom(42);
            err.add_label(TRANSIENT_TRANSACTION_ERROR);
            Err(err)
        })
        .await;

    let err = result.unwrap_err();
    assert!(error_is_convenient_api_timeout(&err), "{}", &err);

    let source = err.source.unwrap();
    assert_eq!(&42, source.get_custom::<i32>().unwrap());
    assert!(source.contains_label(TRANSIENT_TRANSACTION_ERROR));
}

#[tokio::test(flavor = "multi_thread")]
async fn convenient_api_retry_timeout_commit_unknown() {
    if !transactions_supported().await {
        log_uncaptured(
            "Skipping convenient_api_retry_timeout_commit_unknown: no transaction support.",
        );
        return;
    }

    let mut options = get_client_options().await.clone();
    if topology_is_sharded().await {
        options.direct_connection = Some(true);
        options.hosts.drain(1..);
    }

    let client = Client::for_test().options(options).monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    session.convenient_transaction_timeout = Some(Duration::ZERO);
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    let fail_point = FailPoint::fail_command(&["commitTransaction"], FailPointMode::Times(1))
        .error_code(251)
        .error_labels(vec![UNKNOWN_TRANSACTION_COMMIT_RESULT]);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let result = session
        .start_transaction()
        .and_run2(async move |session| {
            coll.find_one(doc! {}).session(session).await?;
            Ok(())
        })
        .await;

    let err = result.unwrap_err();
    assert!(error_is_convenient_api_timeout(&err), "{}", &err);

    let source = err.source.unwrap();
    assert_eq!(Some(251), source.sdam_code());
    assert!(source.contains_label(UNKNOWN_TRANSACTION_COMMIT_RESULT));
}

#[tokio::test(flavor = "multi_thread")]
async fn convenient_api_retry_timeout_commit_transient() {
    if !transactions_supported().await {
        log_uncaptured(
            "Skipping convenient_api_retry_timeout_commit_transient: no transaction support.",
        );
        return;
    }

    let mut options = get_client_options().await.clone();
    if topology_is_sharded().await {
        options.direct_connection = Some(true);
        options.hosts.drain(1..);
    }

    let client = Client::for_test().options(options).monitor_events().await;
    let mut session = client.start_session().await.unwrap();
    session.convenient_transaction_timeout = Some(Duration::ZERO);
    let coll = client
        .database("test_convenient")
        .collection::<Document>("test_convenient");

    let fail_point = FailPoint::fail_command(&["commitTransaction"], FailPointMode::Times(1))
        .error_code(251)
        .error_labels(vec![TRANSIENT_TRANSACTION_ERROR]);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let result = session
        .start_transaction()
        .and_run2(async move |session| {
            coll.find_one(doc! {}).session(session).await?;
            Ok(())
        })
        .await;

    let err = result.unwrap_err();
    assert!(error_is_convenient_api_timeout(&err), "{}", &err);

    let source = err.source.unwrap();
    assert_eq!(Some(251), source.sdam_code());
    assert!(source.contains_label(TRANSIENT_TRANSACTION_ERROR));
}

#[tokio::test]
async fn write_concern_not_inherited() {
    if !transactions_supported().await {
        log_uncaptured("Skipping write_concern_not_inherited: no transaction support.");
        return;
    }

    let client = Client::for_test().await;
    let db = client.database("write_concern_not_inherited");
    let coll: Collection<Document> = db.collection_with_options(
        "test",
        CollectionOptions::builder()
            .write_concern(WriteConcern::nodes(0))
            .build(),
    );
    let _ = coll.drop().write_concern(WriteConcern::majority()).await;
    db.create_collection(coll.name()).await.unwrap();

    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();
    coll.insert_one(doc! { "n": 1 })
        .session(&mut session)
        .await
        .unwrap();
    session.commit_transaction().await.unwrap();

    assert!(coll.find_one(doc! { "n": 1 }).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn convenient_api_retry_backoff_is_enforced() {
    if cfg!(target_os = "macos") {
        log_uncaptured("skipping convenient_api_retry_backoff_is_enforced: flaky on macos");
        return;
    }
    if !transactions_supported().await {
        log_uncaptured("skipping convenient_retry_backoff_is_enforced: transactions not supported");
        return;
    }

    async fn run_test(jitter: f64) -> Duration {
        let mut options = get_client_options().await.clone();
        if topology_is_sharded().await {
            options.hosts.drain(1..);
        }
        let client = Client::for_test().options(options).await;

        let coll_name = "convenient_retry_backoff_is_enforced";
        let db = client.database("db");
        let coll = db.collection(coll_name);
        coll.drop().await.unwrap();
        db.create_collection(coll_name).await.unwrap();

        let fail_point = FailPoint::fail_command(&["commitTransaction"], FailPointMode::Times(13))
            .error_code(251);
        let _guard = client.enable_fail_point(fail_point).await.unwrap();

        let mut session = client.start_session().await.unwrap();
        session.convenient_transaction_jitter = Some(jitter);

        let start = Instant::now();
        session
            .start_transaction()
            .and_run2(async move |session| coll.insert_one(doc! {}).session(session).await)
            .await
            .unwrap();
        start.elapsed()
    }

    let no_jitter = run_test(0f64).await;
    let with_jitter = run_test(1f64).await;

    let difference = with_jitter.abs_diff(no_jitter + Duration::from_millis(2300));
    assert!(
        difference < Duration::from_millis(500),
        "{}",
        difference.as_millis()
    );
}
