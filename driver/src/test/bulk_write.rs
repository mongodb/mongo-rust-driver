use std::{collections::HashMap, time::Duration};

use crate::{
    bson::{doc, spec::BinarySubtype, Binary, DateTime, Document},
    error::{bulk_write::PartialBulkWriteResult, BulkWriteError, Error, ErrorKind},
    options::{InsertOneModel, UpdateOneModel, WriteModel},
    results::UpdateResult,
    test::{
        get_client_options,
        get_max_bson_object_size,
        get_max_message_size_bytes,
        get_max_write_batch_size,
        log_uncaptured,
        server_version_gte,
        server_version_lt,
        topology_is_sharded,
        topology_is_standalone,
        util::fail_point::{FailPoint, FailPointMode},
        Event,
    },
    Client,
    Namespace,
};

impl PartialBulkWriteResult {
    fn inserted_count(&self) -> i64 {
        match self {
            Self::Summary(summary_result) => summary_result.inserted_count,
            Self::Verbose(verbose_result) => verbose_result.summary.inserted_count,
        }
    }

    fn upserted_count(&self) -> i64 {
        match self {
            Self::Summary(summary_result) => summary_result.upserted_count,
            Self::Verbose(verbose_result) => verbose_result.summary.upserted_count,
        }
    }

    fn update_results(&self) -> Option<&HashMap<usize, UpdateResult>> {
        match self {
            Self::Summary(_) => None,
            Self::Verbose(verbose_result) => Some(&verbose_result.update_results),
        }
    }
}

impl Error {
    fn get_bulk_write_error(self) -> BulkWriteError {
        match *self.kind {
            ErrorKind::BulkWrite(bulk_write_error) => bulk_write_error,
            _ => panic!("expected bulk write error, got {self:?}"),
        }
    }
}

macro_rules! require_8_0 {
    ($name:literal) => {
        if server_version_lt(8, 0).await {
            log_uncaptured(format!("skipping {}: bulkWrite requires 8.0+", $name));
            return;
        }
    };
}

// CRUD prose test 3
#[tokio::test]
async fn max_write_batch_size_batching() {
    require_8_0!("max_write_batch_size_batching");

    let client = Client::for_test().monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(doc! { "a": "b" })
        .build();
    let models = vec![model; max_write_batch_size + 1];

    let result = client.bulk_write(models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, max_write_batch_size + 1);

    let mut command_started_events = client
        .events
        .get_command_started_events(&["bulkWrite"])
        .into_iter();

    let first_event = command_started_events
        .next()
        .expect("no first event observed");
    let first_len = first_event.command.get_array("ops").unwrap().len();
    assert_eq!(first_len, max_write_batch_size);

    let second_event = command_started_events
        .next()
        .expect("no second event observed");
    let second_len = second_event.command.get_array("ops").unwrap().len();
    assert_eq!(second_len, 1);
}

// CRUD prose test 4
#[tokio::test]
async fn max_message_size_bytes_batching() {
    require_8_0!("max_message_size_bytes_batching");

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;
    let max_message_size_bytes = get_max_message_size_bytes().await;

    let document = doc! { "a": "b".repeat(max_bson_object_size - 500) };
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(document)
        .build();
    let num_models = max_message_size_bytes / max_bson_object_size + 1;
    let models = vec![model; num_models];

    let result = client.bulk_write(models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let mut command_started_events = client
        .events
        .get_command_started_events(&["bulkWrite"])
        .into_iter();

    let first_event = command_started_events
        .next()
        .expect("no first event observed");
    let first_len = first_event.command.get_array("ops").unwrap().len();
    assert_eq!(first_len, num_models - 1);

    let second_event = command_started_events
        .next()
        .expect("no second event observed");
    let second_len = second_event.command.get_array("ops").unwrap().len();
    assert_eq!(second_len, 1);
}

// CRUD prose test 5
#[tokio::test(flavor = "multi_thread")]
async fn write_concern_error_batches() {
    require_8_0!("write_concern_error_batches");

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    if topology_is_sharded().await {
        options.hosts.drain(1..);
    }
    let client = Client::for_test().options(options).monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let fail_point = FailPoint::fail_command(&["bulkWrite"], FailPointMode::Times(2))
        .write_concern_error(doc! { "code": 91, "errmsg": "Replication is being shut down" });
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let models = vec![
        InsertOneModel::builder()
            .namespace(Namespace::new("db", "coll"))
            .document(doc! { "a": "b" })
            .build();
        max_write_batch_size + 1
    ];
    let error = client.bulk_write(models).ordered(false).await.unwrap_err();

    let bulk_write_error = error.get_bulk_write_error();

    assert_eq!(bulk_write_error.write_concern_errors.len(), 2);

    let partial_result = bulk_write_error.partial_result.unwrap();
    let inserted_count: usize = partial_result.inserted_count().try_into().unwrap();
    assert_eq!(inserted_count, max_write_batch_size + 1);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);
}

// CRUD prose test 6
#[tokio::test]
async fn write_error_batches() {
    require_8_0!("write_error_batches");

    let mut client = Client::for_test().monitor_events().await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let document = doc! { "_id": 1 };
    let collection = client.database("db").collection("coll");
    collection.drop().await.unwrap();
    collection.insert_one(document.clone()).await.unwrap();

    let models = vec![
        InsertOneModel::builder()
            .namespace(collection.namespace())
            .document(document)
            .build();
        max_write_batch_size + 1
    ];

    let error = client
        .bulk_write(models.clone())
        .ordered(false)
        .await
        .unwrap_err();

    let bulk_write_error = error.get_bulk_write_error();

    assert_eq!(
        bulk_write_error.write_errors.len(),
        max_write_batch_size + 1
    );

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);

    client.events.clear_cached_events();

    let error = client.bulk_write(models).ordered(true).await.unwrap_err();

    let bulk_write_error = error.get_bulk_write_error();

    assert_eq!(bulk_write_error.write_errors.len(), 1);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 1);
}

// CRUD prose test 7
#[tokio::test]
async fn successful_cursor_iteration() {
    require_8_0!("successful_cursor_iteration");

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;

    let collection = client.database("db").collection::<Document>("coll");
    collection.drop().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let result = client.bulk_write(models).verbose_results().await.unwrap();
    assert_eq!(result.summary.upserted_count, 2);
    assert_eq!(result.update_results.len(), 2);

    let command_started_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(command_started_events.len(), 1);
}

// CRUD prose test 8
#[tokio::test]
async fn cursor_iteration_in_a_transaction() {
    require_8_0!("cursor_iteration_in_a_transaction");
    if topology_is_standalone().await {
        log_uncaptured(
            "skipping cursor_iteration_in_a_transaction: transactions require a non-standalone \
             topology",
        );
        return;
    }

    let client = Client::for_test().monitor_events().await;

    let max_bson_object_size = get_max_bson_object_size().await;

    let collection = client
        .database("db")
        .collection::<Document>("cursor_iteration_in_a_transaction");
    collection.drop().await.unwrap();

    let mut session = client.start_session().await.unwrap();
    session.start_transaction().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let result = client
        .bulk_write(models)
        .verbose_results()
        .session(&mut session)
        .await
        .unwrap();
    assert_eq!(result.summary.upserted_count, 2);
    assert_eq!(result.update_results.len(), 2);

    let command_started_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(command_started_events.len(), 1);

    session.abort_transaction().await.unwrap();
}

// CRUD prose test 9
#[tokio::test(flavor = "multi_thread")]
async fn failed_cursor_iteration() {
    require_8_0!("failed_cursor_iteration");

    let mut options = get_client_options().await.clone();
    if topology_is_sharded().await {
        options.hosts.drain(1..);
    }
    let client = Client::for_test().options(options).monitor_events().await;
    let mut stream = client.events.stream_all();

    let max_bson_object_size = get_max_bson_object_size().await;

    let fail_point = FailPoint::fail_command(&["getMore"], FailPointMode::Times(1)).error_code(8);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let collection = client
        .database("db")
        .collection::<Document>("failed_cursor_iteration");
    collection.drop().await.unwrap();

    let models = vec![
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
        UpdateOneModel::builder()
            .namespace(collection.namespace())
            .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
            .update(doc! { "$set": { "x": 1 } })
            .upsert(true)
            .build(),
    ];

    let error = client
        .bulk_write(models)
        .verbose_results()
        .await
        .unwrap_err();

    let Some(ref source) = error.source else {
        panic!("Expected error to contain source");
    };
    assert_eq!(source.code(), Some(8));

    let bulk_write_error = error.get_bulk_write_error();
    let partial_result = bulk_write_error.partial_result.unwrap();
    assert_eq!(partial_result.upserted_count(), 2);
    assert_eq!(partial_result.update_results().unwrap().len(), 1);

    let get_more_events = client.events.get_command_started_events(&["getMore"]);
    assert_eq!(get_more_events.len(), 1);

    // killCursors is spawned in the background, so give it some time to be observed
    let kill_cursors_event = stream
        .next_match(Duration::from_millis(250), |event| match event {
            Event::Command(event) if event.command_name() == "killCursors" => true,
            _ => false,
        })
        .await;
    assert!(
        kill_cursors_event.is_some(),
        "did not observe killCursors event"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cursor_error_after_write_error_in_previous_batch() {
    if server_version_lt(8, 0).await {
        log_uncaptured(
            "skipping cursor_error_after_write_error_in_previous_batch: bulkWrite requires 8.0+",
        );
        return;
    }

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    let client = Client::for_test()
        .options(options)
        .use_single_mongos()
        .monitor_events()
        .await;
    let collection = client
        .database("db")
        .collection::<Document>("cursor_error_after_write_error_in_previous_batch");
    collection.drop().await.unwrap();
    let existing = doc! { "_id": 1 };
    collection.insert_one(existing.clone()).await.unwrap();

    let max_write_batch_size = get_max_write_batch_size().await;
    let max_bson_object_size = get_max_bson_object_size().await;
    let insert = collection.insert_one_model(doc! {}).unwrap();
    let duplicate = collection.insert_one_model(existing).unwrap();

    let mut models: Vec<WriteModel> = vec![duplicate.into()];
    models.resize(max_write_batch_size, insert.clone().into());

    // Large upserted IDs force a getMore on the second batch's result cursor.
    for id in ["a", "b"] {
        models.push(
            UpdateOneModel::builder()
                .namespace(collection.namespace())
                .filter(doc! { "_id": id.repeat(max_bson_object_size / 2) })
                .update(doc! { "$set": { "x": 1 } })
                .upsert(true)
                .build()
                .into(),
        );
    }
    models.resize(2 * max_write_batch_size + 1, insert.into());

    let fail_point = FailPoint::fail_command(&["getMore"], FailPointMode::Times(1)).error_code(8);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let error = client
        .bulk_write(models)
        .ordered(false)
        .verbose_results()
        .await
        .unwrap_err();

    let events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(
        events.len(),
        2,
        "the cursor error must stop the third batch"
    );
    assert_eq!(
        error.source.as_ref().and_then(|source| source.code()),
        Some(8)
    );

    let ErrorKind::BulkWrite(bulk_write_error) = *error.kind else {
        panic!("Expected bulk write error, got {error:?}");
    };
    assert_eq!(bulk_write_error.write_errors.len(), 1);
    assert_eq!(bulk_write_error.write_errors[&0].code, 11000);
}

// CRUD prose test 10 not implemented. The driver does not support unacknowledged writes.

// CRUD prose test 11
#[tokio::test]
async fn namespace_batch_splitting() {
    require_8_0!("namespace_batch_splitting");

    let first_namespace = Namespace::new("db", "coll");

    let mut client = Client::for_test().monitor_events().await;

    let max_message_size_bytes = get_max_message_size_bytes().await;
    let max_bson_object_size = get_max_bson_object_size().await;

    let ops_bytes = max_message_size_bytes - 1122;
    let num_models = ops_bytes / max_bson_object_size;

    let model = InsertOneModel::builder()
        .namespace(first_namespace.clone())
        .document(doc! { "a": "b".repeat(max_bson_object_size - 57) })
        .build();
    let mut models = vec![model; num_models];

    let remainder_bytes = ops_bytes % max_bson_object_size;
    if remainder_bytes >= 217 {
        models.push(
            InsertOneModel::builder()
                .namespace(first_namespace.clone())
                .document(doc! { "a": "b".repeat(remainder_bytes - 57) })
                .build(),
        );
    }

    // Case 1: no batch-splitting required

    let mut first_models = models.clone();
    first_models.push(
        InsertOneModel::builder()
            .namespace(first_namespace.clone())
            .document(doc! { "a": "b" })
            .build(),
    );
    let num_models = first_models.len();

    let result = client.bulk_write(first_models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 1);

    let event = &command_started_events[0];

    let ops = event.command.get_array("ops").unwrap();
    assert_eq!(ops.len(), num_models);

    let ns_info = event.command.get_array("nsInfo").unwrap();
    assert_eq!(ns_info.len(), 1);
    let namespace = ns_info[0].as_document().unwrap().get_str("ns").unwrap();
    assert_eq!(namespace, &first_namespace.to_string());

    // Case 2: batch-splitting required

    client.events.clear_cached_events();

    let second_namespace = Namespace::new("db", "c".repeat(200));

    let mut second_models = models.clone();
    second_models.push(
        InsertOneModel::builder()
            .namespace(second_namespace.clone())
            .document(doc! { "a": "b" })
            .build(),
    );
    let num_models = second_models.len();

    let result = client.bulk_write(second_models).await.unwrap();
    let inserted_count: usize = result.inserted_count.try_into().unwrap();
    assert_eq!(inserted_count, num_models);

    let command_started_events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(command_started_events.len(), 2);

    let first_event = &command_started_events[0];

    let first_ops = first_event.command.get_array("ops").unwrap();
    assert_eq!(first_ops.len(), num_models - 1);

    let first_ns_info = first_event.command.get_array("nsInfo").unwrap();
    assert_eq!(first_ns_info.len(), 1);
    let actual_first_namespace = first_ns_info[0]
        .as_document()
        .unwrap()
        .get_str("ns")
        .unwrap();
    assert_eq!(actual_first_namespace, &first_namespace.to_string());

    let second_event = &command_started_events[1];

    let second_ops = second_event.command.get_array("ops").unwrap();
    assert_eq!(second_ops.len(), 1);

    let second_ns_info = second_event.command.get_array("nsInfo").unwrap();
    assert_eq!(second_ns_info.len(), 1);
    let actual_second_namespace = second_ns_info[0]
        .as_document()
        .unwrap()
        .get_str("ns")
        .unwrap();
    assert_eq!(actual_second_namespace, &second_namespace.to_string());
}

// CRUD prose test 12
#[tokio::test]
async fn too_large_client_error() {
    require_8_0!("too_large_client_error");

    let client = Client::for_test().monitor_events().await;
    let max_message_size_bytes = get_max_message_size_bytes().await;

    // Case 1: document too large
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "coll"))
        .document(doc! { "a": "b".repeat(max_message_size_bytes) })
        .build();

    let error = client.bulk_write(vec![model]).await.unwrap_err();
    assert!(error.is_invalid_argument());

    // Case 2: namespace too large
    let model = InsertOneModel::builder()
        .namespace(Namespace::new("db", "c".repeat(max_message_size_bytes)))
        .document(doc! { "a": "b" })
        .build();

    let error = client.bulk_write(vec![model]).await.unwrap_err();
    assert!(error.is_invalid_argument());
}

#[tokio::test]
async fn unsupported_server_client_error() {
    if server_version_gte(8, 0).await {
        log_uncaptured("skipping unsupported_server_client_error: bulk write supported");
        return;
    }

    let client = Client::for_test().await;
    let error = client
        .bulk_write(vec![InsertOneModel::builder()
            .namespace(Namespace::new("db", "coll"))
            .document(doc! { "a": "b" })
            .build()])
        .await
        .unwrap_err();
    assert!(matches!(*error.kind, ErrorKind::IncompatibleServer { .. }));
}

// CRUD prose test 18
#[tokio::test(flavor = "multi_thread")]
async fn top_level_error_after_results() {
    require_8_0!("top_level_error_after_results");

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    let client = Client::for_test()
        .options(options)
        .use_single_mongos()
        .await;

    let batch_size = get_max_write_batch_size().await + 1;

    let fail_point = FailPoint::fail_command(&["bulkWrite"], FailPointMode::Skip(1)).error_code(8);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let coll = client
        .database("db")
        .collection("top_level_error_after_results");
    coll.drop().await.unwrap();

    let model = coll.insert_one_model(doc! { "a": "b" }).unwrap();
    let error = client
        .bulk_write(vec![model; batch_size])
        .await
        .unwrap_err();

    let source = error.source.as_ref().unwrap();
    assert_eq!(source.code(), Some(8));

    let bulk_write_error = error.get_bulk_write_error();
    let partial_result = bulk_write_error.partial_result.unwrap();
    assert_eq!(partial_result.inserted_count() as usize, batch_size - 1);
}

// CRUD prose test 19
#[tokio::test]
async fn client_side_error_after_results() {
    require_8_0!("client_side_error_after_results");

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    let client = Client::for_test()
        .options(options)
        .use_single_mongos()
        .await;

    let max_write_batch_size = get_max_write_batch_size().await;

    let coll = client
        .database("db")
        .collection("client_side_error_after_results");
    coll.drop().await.unwrap();

    let insert_one_model = coll.insert_one_model(doc! { "a": "b" }).unwrap();
    let replace_one_model = coll.replace_one_model(doc! {}, doc! { "$a": "b" }).unwrap();
    let mut models = vec![WriteModel::from(insert_one_model); max_write_batch_size];
    models.push(replace_one_model.into());
    let error = client.bulk_write(models).await.unwrap_err();

    let source = error.source.as_ref().unwrap();
    assert!(source.is_invalid_argument());

    let bulk_write_error = error.get_bulk_write_error();
    let partial_result = bulk_write_error.partial_result.unwrap();
    assert_eq!(
        partial_result.inserted_count() as usize,
        max_write_batch_size
    );
}

// CRUD prose test 20
#[tokio::test(flavor = "multi_thread")]
async fn top_level_error_after_write_errors() {
    require_8_0!("top_level_error_after_write_errors");

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    let client = Client::for_test()
        .options(options)
        .use_single_mongos()
        .await;

    let batch_size = get_max_write_batch_size().await + 1;

    let fail_point = FailPoint::fail_command(&["bulkWrite"], FailPointMode::Skip(1)).error_code(8);
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let coll = client
        .database("db")
        .collection("top_level_error_after_write_errors");
    coll.drop().await.unwrap();

    let model = coll.insert_one_model(doc! { "_id": 1 }).unwrap();
    let error = client
        .bulk_write(vec![model; batch_size])
        .ordered(false)
        .await
        .unwrap_err();

    let source = error.source.as_ref().unwrap();
    assert_eq!(source.code(), Some(8));

    let bulk_write_error = error.get_bulk_write_error();
    assert!(!bulk_write_error.write_errors.is_empty());
}

// CRUD prose test 21
#[tokio::test(flavor = "multi_thread")]
async fn write_concern_error_not_top_level() {
    require_8_0!("write_concern_error_not_top_level");

    let mut options = get_client_options().await.clone();
    options.retry_writes = Some(false);
    let client = Client::for_test()
        .options(options)
        .use_single_mongos()
        .await;

    let batch_size = get_max_write_batch_size().await + 1;

    let fail_point = FailPoint::fail_command(&["bulkWrite"], FailPointMode::Times(2))
        .write_concern_error(doc! { "code": 91, "errmsg": "Replication is being shut down" });
    let _guard = client.enable_fail_point(fail_point).await.unwrap();

    let coll = client.database("db").collection("coll");
    coll.drop().await.unwrap();

    let model = coll.insert_one_model(doc! { "a": "b" }).unwrap();
    let error = client
        .bulk_write(vec![model; batch_size])
        .await
        .unwrap_err();

    assert!(error.source.is_none(), "expected no top-level error");

    let bulk_write_error = error.get_bulk_write_error();

    assert_eq!(bulk_write_error.write_concern_errors.len(), 2);
    assert_eq!(bulk_write_error.write_errors.len(), 0);

    let partial_result = bulk_write_error.partial_result.unwrap();
    assert_eq!(partial_result.inserted_count() as usize, batch_size);
}

// CRUD prose test 22
#[tokio::test(flavor = "multi_thread")]
async fn top_level_error_halts_batches() {
    require_8_0!("top_level_error_halts_batches");

    async fn test(ordered: bool) {
        let client = Client::for_test()
            .use_single_mongos()
            .monitor_events()
            .await;

        let fail_point =
            FailPoint::fail_command(&["bulkWrite"], FailPointMode::Times(1)).error_code(2);
        let _guard = client.enable_fail_point(fail_point).await.unwrap();

        let max_write_batch_size = get_max_write_batch_size().await;

        let models = vec![
            InsertOneModel::builder()
                .namespace(Namespace::new("db", "coll"))
                .document(doc! { "a": "b" })
                .build();
            max_write_batch_size + 1
        ];
        let error = client
            .bulk_write(models)
            .ordered(ordered)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some(2));

        let events = client.events.get_command_started_events(&["bulkWrite"]);
        assert_eq!(events.len(), 1);
    }

    test(true).await;
    test(false).await;
}

// CRUD prose test 23
#[tokio::test(flavor = "multi_thread")]
async fn top_level_error_halts_get_mores() {
    require_8_0!("top_level_error_halts_get_mores");

    async fn test(ordered: bool) {
        let client = Client::for_test()
            .use_single_mongos()
            .monitor_events()
            .await;

        let coll = client.database("db").collection::<Document>("coll");
        coll.drop().await.unwrap();

        let fail_point =
            FailPoint::fail_command(&["getMore"], FailPointMode::Times(1)).error_code(2);
        let _guard = client.enable_fail_point(fail_point).await.unwrap();

        let max_bson_object_size = get_max_bson_object_size().await;

        let models = vec![
            UpdateOneModel::builder()
                .namespace(coll.namespace())
                .filter(doc! { "_id": "a".repeat(max_bson_object_size / 2) })
                .update(doc! { "$set": { "x": 1 } })
                .upsert(true)
                .build(),
            UpdateOneModel::builder()
                .namespace(coll.namespace())
                .filter(doc! { "_id": "b".repeat(max_bson_object_size / 2) })
                .update(doc! { "$set": { "x": 1 } })
                .upsert(true)
                .build(),
            UpdateOneModel::builder()
                .namespace(coll.namespace())
                .filter(doc! { "_id": "c".repeat(max_bson_object_size / 2) })
                .update(doc! { "$set": { "x": 1 } })
                .upsert(true)
                .build(),
        ];
        let error = client
            .bulk_write(models)
            .ordered(ordered)
            .verbose_results()
            .await
            .unwrap_err();
        assert!(matches!(*error.kind, ErrorKind::BulkWrite(..)));
        assert_eq!(error.code(), Some(2));

        let events = client.events.get_command_started_events(&["getMore"]);
        assert_eq!(events.len(), 1);

        client
            .events
            .stream_all()
            .next_match(Duration::from_millis(500), |event| match event {
                Event::Command(event) if event.command_name() == "killCursors" => true,
                _ => false,
            })
            .await
            .expect("no killCursors observed");
    }

    test(true).await;
    test(false).await;
}

#[tokio::test]
async fn replace_one_model_setters() {
    require_8_0!("replace_one_model_setters");

    let client = Client::for_test().monitor_events().await;
    let collection = client
        .database("db")
        .collection::<Document>("replace_one_model_setters");
    collection.drop().await.unwrap();

    let model = collection
        .replace_one_model(doc! { "_id": 1 }, doc! { "x": 1 })
        .unwrap()
        .collation(doc! { "locale": "en" })
        .hint(doc! { "_id": 1 })
        .upsert(true)
        .sort(doc! { "_id": 1 });
    assert_eq!(model.collation, Some(doc! { "locale": "en" }));
    assert_eq!(model.hint, Some(doc! { "_id": 1 }.into()));
    assert_eq!(model.upsert, Some(true));
    assert_eq!(model.sort, Some(doc! { "_id": 1 }));

    let result = client.bulk_write(vec![model]).await.unwrap();
    assert_eq!(result.upserted_count, 1);

    let events = client.events.get_command_started_events(&["bulkWrite"]);
    assert_eq!(events.len(), 1);
    let ops = events[0].command.get_array("ops").unwrap();
    let op = ops[0].as_document().unwrap();
    assert_eq!(
        op.get_document("collation").unwrap(),
        &doc! { "locale": "en" }
    );
    assert_eq!(op.get_document("hint").unwrap(), &doc! { "_id": 1 });
    assert_eq!(op.get_bool("upsert").unwrap(), true);
    assert_eq!(op.get_document("sort").unwrap(), &doc! { "_id": 1 });

    assert_eq!(
        collection.find_one(doc! {}).await.unwrap(),
        Some(doc! { "_id": 1, "x": 1 })
    );
}

#[tokio::test]
async fn write_error_details_of_any_type() {
    require_8_0!("write_error_details_of_any_type");

    let client = Client::for_test().await;
    let db = client.database("bulk_write_error_details");
    db.drop().await.unwrap();
    db.create_collection("test")
        .validator(doc! { "x": { "$type": "string" } })
        .await
        .unwrap();
    let coll = db.collection::<Document>("test");

    let uuid = Binary {
        subtype: BinarySubtype::Uuid,
        bytes: vec![1; 16],
    };
    for document in [
        doc! { "_id": uuid, "x": 1 },
        doc! { "_id": 1, "x": DateTime::from_millis(1) },
    ] {
        let id = document["_id"].clone();
        let models = vec![coll.insert_one_model(document).unwrap()];
        let error = client.bulk_write(models).await.unwrap_err();

        let write_errors = error.get_bulk_write_error().write_errors;
        // DocumentValidationFailure
        assert_eq!(write_errors[&0].code, 121);
        let details = write_errors[&0].details.as_ref().unwrap();
        assert_eq!(details["failingDocumentId"], id);
    }
    assert_eq!(coll.count_documents(doc! {}).await.unwrap(), 0);
}
