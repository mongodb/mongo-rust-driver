use futures::StreamExt;
use opentelemetry::SpanId;

use crate::{
    bson::{doc, Document},
    otel::testing::{ClientTracing, ObserveTracingMessages},
    test::{
        get_client_options,
        log_uncaptured,
        spec::unified_runner::run_unified_tests,
        topology_is_standalone,
        transactions_supported,
        util::fail_point::{FailPoint, FailPointMode},
    },
    Client,
};

#[tokio::test(flavor = "multi_thread")]
async fn run_unified_operation() {
    run_unified_tests(&["open-telemetry", "operation"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn run_unified_transaction() {
    run_unified_tests(&["open-telemetry", "transaction"]).await;
}

// Prose Test 3: getMore inside a withTransaction callback nests under the transaction span
#[tokio::test]
async fn with_transaction_get_more_nests() {
    if !transactions_supported().await {
        log_uncaptured("skipping with_transaction_get_more_nests: requires transactions");
        return;
    }

    // 1. Create a MongoClient with tracing enabled.
    let mut options = get_client_options().await.clone();
    let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
    options.tracing = Some(tracing_opts);
    let client = Client::for_test().options(options).await;

    // 2. Insert three documents into a test collection.
    let coll = client
        .database("with_transaction_get_more_nests")
        .collection::<Document>("test");
    coll.drop().await.unwrap();
    coll.insert_many([
        doc! {"name": "doc one"},
        doc! {"name": "doc two"},
        doc! {"name": "doc three"},
    ])
    .await
    .unwrap();

    // 3. Start a session and call withTransaction. In the callback, create a cursor over that
    //    collection with find and a batchSize of 2, then iterate the cursor until it is exhausted.
    //    This sends exactly one getMore inside the transaction.
    let mut session = client.start_session().await.unwrap();
    session
        .start_transaction()
        .and_run2(async move |session| {
            let mut cursor = coll
                .find(doc! {})
                .session(&mut *session)
                .batch_size(2)
                .await?;
            let mut stream = cursor.stream(session);
            while stream.next().await.is_some() {}

            Ok(())
        })
        .await
        .unwrap();

    // 4. Assert that a transaction span was emitted, and that both the find operation span and the
    //    getMore operation span are nested directly under it.
    let spans = tracing.get_spans();
    let root_spans = spans.get(&SpanId::INVALID).expect("root spans");
    let txn_span = root_spans
        .iter()
        .find(|s| s.name == "transaction")
        .expect("transaction span");
    let child_spans = spans
        .get(&txn_span.span_context.span_id())
        .expect("transaction child spans");
    assert!(child_spans
        .iter()
        .any(|s| s.name == "find with_transaction_get_more_nests.test"));
    assert!(child_spans
        .iter()
        .any(|s| s.name == "getMore with_transaction_get_more_nests.test"));
}

// Prose Test 4: getMore records the cursor id it sent, not the cursor id returned
#[tokio::test]
async fn get_more_cursor_id() {
    // 1. Create a MongoClient with tracing enabled.
    let mut options = get_client_options().await.clone();
    let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
    options.tracing = Some(tracing_opts);
    let client = Client::for_test().options(options).await;

    // 2. Insert three documents into a test collection.
    let coll = client
        .database("get_more_cursor_id")
        .collection::<Document>("test");
    coll.drop().await.unwrap();
    coll.insert_many([
        doc! {"name": "doc one"},
        doc! {"name": "doc two"},
        doc! {"name": "doc three"},
    ])
    .await
    .unwrap();

    // 3. Create a cursor over that collection with find and a batchSize of 2. Consume the first
    //    batch, then record the cursor id before iterating further.
    let mut cursor = coll.find(doc! {}).batch_size(2).await.unwrap();
    cursor.next().await.unwrap().unwrap();
    cursor.next().await.unwrap().unwrap();
    let cursor_id = cursor.raw().unwrap().id();

    // 4. Iterate the cursor until it is exhausted. This sends exactly one getMore, and the server's
    //    reply to that getMore returns a cursor id of 0.
    while cursor.next().await.is_some() {}

    // 5. Assert that both the getMore operation span and the getMore command span have a
    //    db.mongodb.cursor_id attribute whose value equals the cursor id recorded in step 3.
    let spans = tracing.get_spans();
    let op_span = spans
        .values()
        .flat_map(|v| v.iter())
        .find(|s| s.name == "getMore get_more_cursor_id.test")
        .expect("operation span");
    assert!(op_span
        .attributes
        .iter()
        .any(|a| a.key.as_str() == "db.mongodb.cursor_id"
            && a.value == opentelemetry::Value::I64(cursor_id)));
    let cmd_span = spans
        .get(&op_span.span_context.span_id())
        .expect("operation span children")
        .iter()
        .find(|s| s.name == "getMore")
        .expect("command span");
    assert!(cmd_span
        .attributes
        .iter()
        .any(|a| a.key.as_str() == "db.mongodb.cursor_id"
            && a.value == opentelemetry::Value::I64(cursor_id)));
}

// Prose Test 5: error.type is the exception class name for a non-server error
#[tokio::test(flavor = "multi_thread")]
async fn error_type_is_exception_type_non_server_err() {
    // Fail points can misdirect on replicated topologies.
    if !topology_is_standalone().await {
        log_uncaptured(
            "skipping error_type_is_exception_type_non_server_err: non-standalone topology",
        );
        return;
    }

    // 1. Create a MongoClient with tracing enabled and retryReads disabled.
    let mut options = get_client_options().await.clone();
    let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
    options.tracing = Some(tracing_opts);
    options.retry_reads = Some(false);
    let client = Client::for_test().options(options).await;

    // 2. Configure a failCommand fail point on find with closeConnection: true.
    let fail_point =
        FailPoint::fail_command(&["find"], FailPointMode::AlwaysOn).close_connection(true);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    // 3. Call find on a test collection and let it fail.
    let result = client
        .database("error_type_is_exception_type_non_server_err")
        .collection::<Document>("test")
        .find(doc! {})
        .await;
    assert!(result.is_err());

    // 4. Assert that the command span's error.type attribute equals its exception.type attribute.
    let spans = tracing.get_spans();
    let cmd_span = spans
        .values()
        .flat_map(|v| v.iter())
        .find(|s| s.name == "find")
        .expect("command span");
    let error_type = cmd_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "error.type")
        .expect("error.type");
    let exception_type = cmd_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "exception.type")
        .expect("exception.type");
    assert_eq!(error_type.value, exception_type.value);

    // 5. Assert that the operation span's error.type attribute equals its exception.type attribute.
    let op_span = spans
        .values()
        .flat_map(|v| v.iter())
        .find(|s| s.name == "find error_type_is_exception_type_non_server_err.test")
        .expect("operation span");
    let error_type = op_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "error.type")
        .expect("error.type");
    let exception_type = op_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "exception.type")
        .expect("exception.type");
    assert_eq!(error_type.value, exception_type.value);
}

// Prose Test 6: error.type on the operation span is the exception class name for a server error
#[tokio::test(flavor = "multi_thread")]
async fn error_type_is_exception_type_server_err() {
    // Fail points can misdirect on replicated topologies.
    if !topology_is_standalone().await {
        log_uncaptured("skipping error_type_is_exception_type_server_err: non-standalone topology");
        return;
    }

    // 1. Create a MongoClient with tracing enabled.
    let mut options = get_client_options().await.clone();
    let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
    options.tracing = Some(tracing_opts);
    let client = Client::for_test().options(options).await;

    // 2. Configure a failCommand fail point on find with a non-retryable errorCode.
    let fail_point = FailPoint::fail_command(&["find"], FailPointMode::AlwaysOn).error_code(1234);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    // 3. Call find on a test collection and let it fail.
    let result = client
        .database("error_type_is_exception_type_non_server_err")
        .collection::<Document>("test")
        .find(doc! {})
        .await;
    assert!(result.is_err());

    // 4. Assert that the operation span's error.type attribute equals its exception.type attribute,
    // and that both differ from the db.response.status_code attribute on the find command span.
    let spans = tracing.get_spans();
    let cmd_span = spans
        .values()
        .flat_map(|v| v.iter())
        .find(|s| s.name == "find")
        .expect("command span");
    let status_code = cmd_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "db.response.status_code")
        .expect("db.response.status_code");
    let op_span = spans
        .values()
        .flat_map(|v| v.iter())
        .find(|s| s.name == "find error_type_is_exception_type_non_server_err.test")
        .expect("operation span");
    let error_type = op_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "error.type")
        .expect("error.type");
    let exception_type = op_span
        .attributes
        .iter()
        .find(|a| a.key.as_str() == "exception.type")
        .expect("exception.type");
    assert_eq!(error_type.value, exception_type.value);
    assert_ne!(error_type.value, status_code.value);
    assert_ne!(exception_type.value, status_code.value);
}

mod server_trace {
    use std::{collections::HashSet, path::PathBuf, sync::LazyLock};

    use serde_json::Value;
    use tokio::time::Duration;

    use super::*;

    /// Prose Test 7: Server spans join the driver's trace
    #[tokio::test]
    #[ignore]
    async fn server_span_joins_driver_trace() {
        // 1. Create a MongoClient with tracing enabled.
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        let client = Client::for_test().options(options).await;

        // 2. Perform an insertOne operation on a test collection and record the driver's command
        //    span for the resulting insert command (its traceId and spanId).
        client
            .database("server_trace")
            .collection::<Document>("test")
            .insert_one(doc! {})
            .await
            .unwrap();
        let spans = tracing.get_spans();
        let cmd_span = spans
            .values()
            .flatten()
            .find(|s| s.name == "insert")
            .expect("insert command span");
        let trace_id = cmd_span.span_context.trace_id();
        let span_id = cmd_span.span_context.span_id();

        // 3. Poll OTEL_TRACE_DIR until a server span appears whose traceId equals the command
        //    span's traceId, or the timeout elapses.
        let trace_id_hex = trace_id.to_string();
        let found = find_spans(|span| span["traceId"] == trace_id_hex, 1).await;

        // 4. Assert that exactly one such server span exists for the insert command and that its
        //    parentSpanId equals the driver command span's spanId.
        let [server_span] = found.as_slice() else {
            panic!("expected a single span, got {found:#?}");
        };
        assert_eq!(server_span["name"], "insert");
        assert_eq!(server_span["parentSpanId"], span_id.to_string());
    }

    /// Prose Test 8: One server span per retry attempt
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn one_server_span_per_retry() {
        // 1. Create a MongoClient with tracing enabled and retryable reads enabled (the default).
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        options.retry_reads = Some(true);
        let client = Client::for_test()
            .options(options)
            .use_single_mongos()
            .await;

        // 2. Configure the following failpoint:
        let _fp = client.enable_fail_point(
            FailPoint::fail_command(&["find"], FailPointMode::Times(1)).error_code(91),  // ShutdownInProgress (retryable)
        ).await.unwrap();

        // 3. Perform a find operation and assert it succeeds. Record the driver's command spans for
        //    both find attempts (the failed first attempt and the successful retry); assert they
        //    share one traceId and have distinct spanId values.
        client
            .database("one_server_span_per_retry")
            .collection::<Document>("test")
            .find(doc! {})
            .await
            .unwrap();
        let spans = tracing.get_spans();
        let cmd_spans: Vec<_> = spans
            .values()
            .flatten()
            .filter(|s| s.name == "find")
            .collect();
        let &[fail_span, retry_span] = cmd_spans.as_slice() else {
            panic!("expected 2 spans, got {cmd_spans:#?}");
        };
        assert_eq!(
            fail_span.span_context.trace_id(),
            retry_span.span_context.trace_id()
        );
        assert_ne!(
            fail_span.span_context.span_id(),
            retry_span.span_context.span_id()
        );

        // 4. Poll OTEL_TRACE_DIR for server spans with that traceId.
        let trace_id_hex = fail_span.span_context.trace_id().to_string();
        let found = find_spans(|span| span["traceId"] == trace_id_hex, 2).await;

        // 5. Assert that there are exactly two server spans whose parentSpanId is one of the two
        //    command span spanIds, and that each attempt's command span has exactly one such child
        //    (i.e. the server spans are parented per attempt, not both under one span).
        let fail_span_id = fail_span.span_context.span_id().to_string();
        let retry_span_id = retry_span.span_context.span_id().to_string();
        let expected_ids = [fail_span_id.as_str(), retry_span_id.as_str()];
        assert_eq!(
            found
                .iter()
                .filter(|span| expected_ids.contains(&span["parentSpanId"].as_str().unwrap()))
                .count(),
            2,
            "expected 2 spans parented by {expected_ids:?}, span list {found:#?}",
        );
        for id in expected_ids {
            assert_eq!(
                found
                    .iter()
                    .filter(|span| span["parentSpanId"] == id)
                    .count(),
                1,
                "expected 1 span parented by {id:?}, span list {found:#?}",
            );
        }
    }

    // Prose Test 9: No trace context for authentication and monitoring commands
    #[tokio::test]
    #[ignore]
    async fn no_trace_for_auth() {
        // 1. Create a MongoClient with tracing enabled against a deployment that requires
        //    authentication.
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        options.retry_reads = Some(true);
        let client = Client::for_test()
            .options(options)
            .use_single_mongos()
            .await;

        // 2.Perform a find operation on a test collection, so that connection handshakes,
        // authentication (e.g. saslStart/saslContinue), and server monitoring (hello) have all
        // occurred.
        client
            .database("no_trace_for_auth")
            .collection::<Document>("test")
            .find(doc! {})
            .await
            .unwrap();

        // 3. Record the set of traceId values of every span emitted by the driver.
        let spans = tracing.get_spans();
        let trace_ids: HashSet<_> = spans
            .values()
            .flatten()
            .map(|s| s.span_context.trace_id().to_string())
            .collect();
        let find_span = spans
            .values()
            .flatten()
            .find(|s| s.name == "find")
            .expect("find command span");

        // 4. Poll OTEL_TRACE_DIR until the server span for the find command appears (this bounds
        //    the wait for the remaining assertions), then collect all server spans whose traceId is
        //    in the recorded set.
        let find_id_hex = find_span.span_context.trace_id().to_string();
        find_spans(|s| s["traceId"] == find_id_hex, 1).await;
        let found = find_spans(
            |s| {
                s["traceId"]
                    .as_str()
                    .is_some_and(|tid| trace_ids.contains(tid))
            },
            0,
        )
        .await;

        // 5. Assert that no collected server span corresponds to an authentication or monitoring
        //    command (hello, legacy hello, saslStart, saslContinue, authenticate): the driver
        //    attaches no trace context to those commands, so any server spans they produce cannot
        //    join the driver's traces.
        const DISALLOWED_COMMANDS: &[&str] = &[
            "hello",
            "isMaster",
            "ismaster",
            "saslStart",
            "saslContinue",
            "authenticate",
            "getnonce",
        ];
        assert!(
            !found.iter().any(|s| s["name"]
                .as_str()
                .is_some_and(|n| DISALLOWED_COMMANDS.contains(&n))),
            "span for auth or monitoring command present: {:#?}",
            found,
        );
    }

    async fn find_spans(pred: impl Fn(&Value) -> bool, min_count: usize) -> Vec<Value> {
        const TIMEOUT: Duration = Duration::from_secs(30);
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            let found: Vec<_> = read_spans().into_iter().filter(&pred).collect();
            if found.len() >= min_count {
                return found;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!(
                    "timed out waiting for {min_count} spans in {TRACE_DIR:?}, found {found:#?}"
                );
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    static TRACE_DIR: LazyLock<PathBuf> = LazyLock::new(|| {
        let dir = std::env::var("OTEL_TRACE_DIR").expect("env var OTEL_TRACE_DIR unset");
        if dir.is_empty() {
            panic!("env var OTEL_TRACE_DIR empty");
        }
        PathBuf::from(dir)
    });

    fn read_spans() -> Vec<Value> {
        let mut out = vec![];
        for entry in walkdir::WalkDir::new(&*TRACE_DIR)
            .into_iter()
            .filter_map(Result::ok)
        {
            if !entry.file_type().is_file() {
                continue;
            }
            eprintln!("reading {:?}", entry.path());
            let text = match std::fs::read_to_string(entry.path()) {
                Ok(text) => text,
                Err(e) => {
                    eprintln!("unable to read {:?}: {e}", entry.path());
                    continue;
                }
            };
            for line in text.lines().filter(|l| !l.trim().is_empty()) {
                let Ok(batch) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                for rs in batch["resourceSpans"].as_array().into_iter().flatten() {
                    for ss in rs["scopeSpans"].as_array().into_iter().flatten() {
                        out.extend(ss["spans"].as_array().into_iter().flatten().cloned());
                    }
                }
            }
        }

        out
    }
}

#[cfg(feature = "tracing-unstable")]
mod log_correlation {
    use super::*;
    use std::time::Duration;

    use opentelemetry::{trace::TraceId, SpanId};
    use opentelemetry_sdk::trace::SpanData;

    use crate::{
        client::auth::AuthMechanism,
        options::{ClientOptions, ServerAddress},
        otel::testing::{CapturedLog, LogCapture},
        test::{auth_enabled, topology_is_load_balanced, transactions_supported},
        trace::{
            COMMAND_TRACING_EVENT_TARGET,
            CONNECTION_TRACING_EVENT_TARGET,
            SERVER_SELECTION_TRACING_EVENT_TARGET,
            TOPOLOGY_TRACING_EVENT_TARGET,
        },
    };

    const WAIT: Duration = Duration::from_secs(10);

    fn ids(span: &SpanData) -> (TraceId, SpanId) {
        (span.span_context.trace_id(), span.span_context.span_id())
    }

    /// The single root span with the given name.
    fn root_span(tracing: &ClientTracing, name: &str) -> SpanData {
        let spans = tracing.get_spans();
        let matching: Vec<_> = spans
            .get(&SpanId::INVALID)
            .into_iter()
            .flatten()
            .filter(|s| s.name == name)
            .collect();
        let &[span] = matching.as_slice() else {
            panic!("expected 1 root span named {name:?}, got {matching:#?}");
        };
        span.clone()
    }

    /// Asserts that every message with one of the given names carries the expected ids, and that
    /// each name was seen at least once.
    fn assert_messages_carry(logs: &[CapturedLog], names: &[&str], expected: (TraceId, SpanId)) {
        for name in names {
            let matching: Vec<_> = logs.iter().filter(|l| l.message == *name).collect();
            assert!(!matching.is_empty(), "no {name:?} message in {logs:#?}");
            for message in matching {
                assert_eq!(message.span, Some(expected), "wrong span for {message:#?}");
            }
        }
    }

    /// Prose Test 10: Command log messages carry their own command span
    #[tokio::test(flavor = "multi_thread")]
    async fn command_messages_carry_command_span() {
        // 1. Create a MongoClient with tracing enabled, retryReads enabled, and the command log
        //    component at debug.
        let logs = LogCapture::new(&[COMMAND_TRACING_EVENT_TARGET]);
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        options.retry_reads = Some(true);
        let client = Client::for_test()
            .options(options)
            .use_single_mongos()
            .await;
        logs.only_client(&client);

        // 2. Configure a failCommand fail point on find with errorCode: 91 and times: 1.
        let _fp = client
            .enable_fail_point(
                FailPoint::fail_command(&["find"], FailPointMode::Times(1)).error_code(91),
            )
            .await
            .unwrap();

        // 3. Call find on a test collection; it fails once and succeeds on retry.
        client
            .database("log_correlation")
            .collection::<Document>("test")
            .find(doc! {})
            .await
            .unwrap();

        // 4. Record the two find command spans under the operation span, in order. Match the four
        //    command messages to the two attempts in emission order.
        let spans = tracing.get_spans();
        let op_spans: Vec<_> = spans
            .get(&SpanId::INVALID)
            .unwrap()
            .iter()
            .filter(|s| s.name.starts_with("find "))
            .collect();
        let &[op_span] = op_spans.as_slice() else {
            panic!("expected 1 find operation span, got {op_spans:#?}");
        };
        let mut cmd_spans: Vec<_> = spans
            .get(&op_span.span_context.span_id())
            .map(|v| v.iter().filter(|s| s.name == "find").collect())
            .unwrap_or_default();
        cmd_spans.sort_by_key(|s| s.start_time);
        let &[first_span, second_span] = cmd_spans.as_slice() else {
            panic!("expected 2 find command spans, got {cmd_spans:#?}");
        };

        let messages: Vec<_> = logs
            .logs()
            .into_iter()
            .filter(|l| l.attributes.get("commandName").map(String::as_str) == Some("find"))
            .collect();
        let names: Vec<_> = messages.iter().map(|m| m.message.as_str()).collect();
        assert_eq!(
            names,
            [
                "Command started",
                "Command failed",
                "Command started",
                "Command succeeded"
            ]
        );

        // 5./6. Each attempt's messages carry that attempt's command span's trace id and span id.
        for (attempt, span) in [
            (&messages[0..2], first_span),
            (&messages[2..4], second_span),
        ] {
            let expected = (span.span_context.trace_id(), span.span_context.span_id());
            for message in attempt {
                assert_eq!(message.span, Some(expected), "wrong span for {message:#?}");
            }
        }

        // 7. None of the four messages carries the operation span's id.
        for message in &messages {
            assert_ne!(
                message.span.map(|(_, span_id)| span_id),
                Some(op_span.span_context.span_id()),
            );
        }

        // 8. Disable the fail point: `_fp` is dropped.
    }

    /// Prose Test 11: Operation-path log messages carry the operation span
    #[tokio::test(flavor = "multi_thread")]
    async fn operation_path_messages_carry_operation_span() {
        if topology_is_load_balanced().await {
            log_uncaptured("skipping operation_path_messages_carry_operation_span: load balanced");
            return;
        }

        // 1. Create a MongoClient with tracing enabled and the serverSelection and connection log
        //    components at debug.
        let logs = LogCapture::new(&[
            SERVER_SELECTION_TRACING_EVENT_TARGET,
            CONNECTION_TRACING_EVENT_TARGET,
        ]);
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        let client = Client::for_test().options(options).await;
        logs.only_client(&client);

        // 2. Perform an insertOne on a test collection and record its operation span.
        logs.clear();
        client
            .database("log_correlation")
            .collection::<Document>("test")
            .insert_one(doc! {})
            .await
            .unwrap();
        let op_span = root_span(&tracing, "insert log_correlation.test");

        // 3. Assert that the operation-path messages carry the operation span's ids.
        const OP_MESSAGES: &[&str] = &[
            "Server selection started",
            "Server selection succeeded",
            "Connection checkout started",
            "Connection checked out",
            "Connection checked in",
        ];
        // The check-in is emitted by the pool's background task, so it may arrive after the
        // operation completes.
        let captured = logs
            .wait_for(WAIT, |logs| {
                logs.iter().any(|l| l.message == "Connection checked in")
            })
            .await;
        assert_messages_carry(&captured, OP_MESSAGES, ids(&op_span));

        // 4. Create a second MongoClient with tracing enabled, the serverSelection log component at
        //    debug, a host that does not exist, and a short serverSelectionTimeoutMS.
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        let options = ClientOptions {
            hosts: vec![ServerAddress::parse("nonexistent.invalid:27017").unwrap()],
            server_selection_timeout: Some(Duration::from_millis(500)),
            tracing: Some(tracing_opts),
            ..Default::default()
        };
        let bad_client = Client::with_options(options).unwrap();
        logs.only_client(&bad_client);

        // 5. Perform an insertOne; it fails with a server selection error. Record its operation
        //    span.
        logs.clear();
        bad_client
            .database("log_correlation")
            .collection::<Document>("test")
            .insert_one(doc! {})
            .await
            .unwrap_err();
        let op_span = root_span(&tracing, "insert log_correlation.test");

        // 6. Assert that the waiting and failure messages carry that operation span's ids.
        assert_messages_carry(
            &logs.logs(),
            &[
                "Waiting for suitable server to become available",
                "Server selection failed",
            ],
            ids(&op_span),
        );
        drop(bad_client);

        // 7-10 require SCRAM authentication, because only SCRAM sends saslContinue as a
        //    standalone command.
        let base_options = get_client_options().await.clone();
        let scram = auth_enabled().await
            && base_options.credential.as_ref().is_some_and(|c| {
                matches!(
                    c.mechanism,
                    None | Some(AuthMechanism::ScramSha1) | Some(AuthMechanism::ScramSha256)
                )
            });
        if !scram {
            log_uncaptured("skipping connection checkout failure check: requires SCRAM auth");
            return;
        }

        // 7. Configure a failCommand fail point on saslContinue with closeConnection: true and an
        //    appName unique to this test.
        let app_name = "log_correlation_checkout_failure";
        // On a sharded cluster the fail point only applies to the mongos it was set on, so both
        // clients must use the same single mongos.
        let setup_client = Client::for_test().use_single_mongos().await;
        let _fp = setup_client
            .enable_fail_point(
                FailPoint::fail_command(&["saslContinue"], FailPointMode::Times(1))
                    .close_connection(true)
                    .app_name(app_name),
            )
            .await
            .unwrap();

        // 8. Create a third MongoClient with tracing enabled, the connection log component at
        //    debug, that appName, retryReads: false, and a high heartbeatFrequencyMS.
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        let mut options = base_options;
        options.tracing = Some(tracing_opts);
        options.app_name = Some(app_name.to_string());
        options.retry_reads = Some(false);
        options.heartbeat_freq = Some(Duration::from_secs(10));
        let third_client = Client::for_test()
            .options(options)
            .use_single_mongos()
            .await;
        logs.only_client(&third_client);

        // 9. Perform a find on a test collection; it fails. Record its operation span.
        logs.clear();
        third_client
            .database("log_correlation")
            .collection::<Document>("test")
            .find(doc! {})
            .await
            .unwrap_err();
        let op_span = root_span(&tracing, "find log_correlation.test");

        // 10. Assert that the checkout started and failed messages carry that operation span's ids.
        assert_messages_carry(
            &logs.logs(),
            &["Connection checkout started", "Connection checkout failed"],
            ids(&op_span),
        );
    }

    /// Prose Test 12: Log messages inside a transaction
    #[tokio::test(flavor = "multi_thread")]
    async fn messages_inside_transaction() {
        if !transactions_supported().await {
            log_uncaptured("skipping messages_inside_transaction: requires transactions");
            return;
        }

        // 1. Create a MongoClient with tracing enabled and the command, serverSelection, and
        //    connection log components at debug.
        let logs = LogCapture::new(&[
            COMMAND_TRACING_EVENT_TARGET,
            SERVER_SELECTION_TRACING_EVENT_TARGET,
            CONNECTION_TRACING_EVENT_TARGET,
        ]);
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        let client = Client::for_test().options(options).await;
        logs.only_client(&client);
        let coll = client
            .init_db_and_coll("log_correlation", "transaction")
            .await;

        // 2. Start a session and run a transaction; in the callback, perform an insertOne on a test
        //    collection.
        logs.clear();
        let mut session = client.start_session().await.unwrap();
        session
            .start_transaction()
            .and_run2(async move |session| {
                coll.insert_one(doc! {}).session(&mut *session).await?;
                Ok(())
            })
            .await
            .unwrap();

        // 3. Record the transaction span, the insert operation span under it, and the insert
        //    command span under that.
        let spans = tracing.get_spans();
        let txn_span = spans
            .get(&SpanId::INVALID)
            .unwrap()
            .iter()
            .find(|s| s.name == "transaction")
            .expect("transaction span");
        let op_span = spans[&txn_span.span_context.span_id()]
            .iter()
            .find(|s| s.name == "insert log_correlation.transaction")
            .expect("insert operation span");
        let cmd_span = spans[&op_span.span_context.span_id()]
            .iter()
            .find(|s| s.name == "insert")
            .expect("insert command span");
        let txn_trace_id = txn_span.span_context.trace_id();
        let txn_span_id = txn_span.span_context.span_id();

        // The messages from setup operations (e.g. the collection creation above) can arrive after
        // the log was cleared, so only consider messages in this transaction's trace.
        let in_txn = |l: &CapturedLog| l.span.is_some_and(|(trace_id, _)| trace_id == txn_trace_id);
        // The check-in is emitted by the pool's background task, so it may arrive after the
        // operation completes.
        let captured = logs
            .wait_for(WAIT, |logs| {
                logs.iter()
                    .any(|l| in_txn(l) && l.message == "Connection checked in")
            })
            .await;
        let captured: Vec<_> = captured.into_iter().filter(in_txn).collect();
        // The first message of each kind belongs to the insert, which is the first operation in
        // the transaction (the commit that follows emits its own set).
        let first = |name: &str, command: Option<&str>| -> CapturedLog {
            captured
                .iter()
                .find(|l| {
                    l.message == name
                        && command.is_none_or(|c| {
                            l.attributes.get("commandName").map(String::as_str) == Some(c)
                        })
                })
                .unwrap_or_else(|| panic!("no {name:?} message in {captured:#?}"))
                .clone()
        };

        // 4. Assert that the insert command's messages carry the command span's id and the
        //    transaction span's trace id.
        for name in ["Command started", "Command succeeded"] {
            let message = first(name, Some("insert"));
            assert_eq!(
                message.span,
                Some((txn_trace_id, cmd_span.span_context.span_id())),
                "wrong span for {message:#?}",
            );
        }

        // 5. Assert that the operation-path messages emitted for the insert carry the insert
        //    operation span's id and the transaction span's trace id, and not the transaction
        //    span's id.
        for name in [
            "Server selection started",
            "Server selection succeeded",
            "Connection checkout started",
            "Connection checked out",
            "Connection checked in",
        ] {
            let message = first(name, None);
            assert_eq!(
                message.span,
                Some((txn_trace_id, op_span.span_context.span_id())),
                "wrong span for {message:#?}",
            );
            assert_ne!(message.span.map(|(_, s)| s), Some(txn_span_id));
        }
    }

    /// Prose Test 13: Background log messages are not attributed to an operation
    #[tokio::test(flavor = "multi_thread")]
    async fn background_messages_not_attributed_to_operation() {
        if topology_is_load_balanced().await {
            log_uncaptured(
                "skipping background_messages_not_attributed_to_operation: load balanced",
            );
            return;
        }

        // 1. Create a MongoClient with tracing enabled and the topology log component at debug.
        let logs = LogCapture::new(&[TOPOLOGY_TRACING_EVENT_TARGET]);
        let mut options = get_client_options().await.clone();
        let (tracing, tracing_opts) = ClientTracing::new(&ObserveTracingMessages::default());
        options.tracing = Some(tracing_opts);
        // Heartbeat frequently so the test doesn't have to wait long for one.
        options.heartbeat_freq = Some(Duration::from_millis(500));
        options.test_options_mut().min_heartbeat_freq = Some(Duration::from_millis(100));
        let client = Client::for_test().options(options).await;
        logs.only_client(&client);

        // 2. Perform an insertOne on a test collection and record its trace id.
        client
            .database("log_correlation")
            .collection::<Document>("test")
            .insert_one(doc! {})
            .await
            .unwrap();
        let op_span = root_span(&tracing, "insert log_correlation.test");
        let op_trace_id = op_span.span_context.trace_id();
        let all_span_ids: Vec<SpanId> = tracing
            .get_spans()
            .values()
            .flatten()
            .map(|s| s.span_context.span_id())
            .collect();
        let after_op = logs.logs().len();

        // 3. Wait until a "Server heartbeat succeeded" message is observed after the operation
        //    completed.
        let captured = logs
            .wait_for(WAIT, |logs| {
                logs[after_op..]
                    .iter()
                    .any(|l| l.message == "Server heartbeat succeeded")
            })
            .await;
        let later = &captured[after_op..];
        assert!(
            later
                .iter()
                .any(|l| l.message == "Server heartbeat succeeded"),
            "no heartbeat observed after the operation: {captured:#?}",
        );

        // 4. Assert that every topology message emitted after the operation completed carries
        //    neither the operation's trace id nor the span id of any span it emitted.
        for message in later {
            if let Some((trace_id, span_id)) = message.span {
                assert_ne!(trace_id, op_trace_id, "{message:#?}");
                assert!(!all_span_ids.contains(&span_id), "{message:#?}");
            }
        }
    }
}
