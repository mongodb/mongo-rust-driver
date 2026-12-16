use std::cmp::Ord;

use crate::{
    bson::RawDocumentBuf,
    bson_compat::cstr,
    error::ErrorKind,
    options::{DatabaseOptions, WriteConcern},
    test::server_version_gte,
};
use futures::{stream::TryStreamExt, StreamExt};
use serde::Deserialize;

use crate::{
    action::Action,
    bson::{doc, Document},
    error::Result,
    options::{
        ClusteredIndex,
        Collation,
        CreateCollectionOptions,
        IndexOptionDefaults,
        ValidationAction,
        ValidationLevel,
    },
    results::{CollectionSpecification, CollectionType},
    test::{log_uncaptured, server_version_lt},
    Client,
    Cursor,
    Database,
};

async fn get_coll_info(db: &Database, filter: Option<Document>) -> Vec<CollectionSpecification> {
    let mut colls: Vec<CollectionSpecification> = db
        .list_collections()
        .optional(filter, |b, f| b.filter(f))
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    colls.sort_by(|c1, c2| c1.name.cmp(&c2.name));

    colls
}

#[tokio::test]
async fn list_collections() {
    let client = Client::for_test().await;
    let db = client.database("list_collections");
    db.drop().await.unwrap();

    let colls: Result<Vec<_>> = db.list_collections().await.unwrap().try_collect().await;
    assert_eq!(colls.unwrap().len(), 0);

    let coll_names = &[
        "list_collections1",
        "list_collections2",
        "list_collections3",
    ];

    for coll_name in coll_names {
        db.collection(coll_name)
            .insert_one(doc! { "x": 1 })
            .await
            .unwrap();
    }

    let colls = get_coll_info(&db, None).await;
    assert_eq!(colls.len(), coll_names.len());

    for (i, coll) in colls.into_iter().enumerate() {
        assert_eq!(&coll.name, &coll_names[i]);
        assert_eq!(&coll.collection_type, &CollectionType::Collection);
        assert!(!coll.info.read_only);
    }
}

#[tokio::test]
async fn list_collections_filter() {
    let client = Client::for_test().await;
    let db = client.database("list_collections_filter");
    db.drop().await.unwrap();

    let colls: Result<Vec<_>> = db.list_collections().await.unwrap().try_collect().await;
    assert_eq!(colls.unwrap().len(), 0);

    let coll_names = &["bar", "baz", "foo"];
    for coll_name in coll_names {
        db.collection(coll_name)
            .insert_one(doc! { "x": 1 })
            .await
            .unwrap();
    }

    let filter = doc! {
        "name": {
            "$lt": "c"
        }
    };
    let coll_names = &coll_names[..coll_names.len() - 1];

    let colls = get_coll_info(&db, Some(filter)).await;
    assert_eq!(colls.len(), coll_names.len());

    for (i, coll) in colls.into_iter().enumerate() {
        assert_eq!(&coll.name, &coll_names[i]);
        assert_eq!(&coll.collection_type, &CollectionType::Collection);
        assert!(!coll.info.read_only);
    }
}

#[tokio::test]
async fn list_collection_names() {
    let client = Client::for_test().await;
    let db = client.database("list_collection_names");
    db.drop().await.unwrap();

    assert!(db.list_collection_names().await.unwrap().is_empty());

    let expected_colls = &[
        "list_collection_names1",
        "list_collection_names2",
        "list_collection_names3",
    ];

    for coll in expected_colls {
        db.collection(coll)
            .insert_one(doc! { "x": 1 })
            .await
            .unwrap();
    }

    let mut actual_colls = db.list_collection_names().await.unwrap();
    actual_colls.sort();

    assert_eq!(&actual_colls, expected_colls);
}

#[tokio::test]
async fn collection_management() {
    let client = Client::for_test().await;
    let db = client.database("collection_management");
    db.drop().await.unwrap();

    assert!(db.list_collection_names().await.unwrap().is_empty());

    db.create_collection("collection_management1")
        .await
        .unwrap();

    let collation = Collation::builder().locale("en_US".to_string()).build();
    let options = CreateCollectionOptions::builder()
        .capped(true)
        .size(512)
        .max(50)
        .storage_engine(doc! { "wiredTiger": {} })
        .validator(doc! { "x" : { "$gt": 0 } })
        .validation_level(ValidationLevel::Moderate)
        .validation_action(ValidationAction::Error)
        .collation(collation.clone())
        .index_option_defaults(
            IndexOptionDefaults::builder()
                .storage_engine(doc! { "wiredTiger": {} })
                .build(),
        )
        .build();

    db.create_collection("collection_management2")
        .with_options(options.clone())
        .await
        .unwrap();

    let view_options = CreateCollectionOptions::builder()
        .view_on("collection_management2".to_string())
        .pipeline(vec![doc! { "$match": {} }])
        .build();
    db.create_collection("collection_management3")
        .with_options(view_options.clone())
        .await
        .unwrap();

    let mut colls = get_coll_info(
        &db,
        Some(doc! { "name": { "$regex": "^collection_management" } }),
    )
    .await;
    assert_eq!(colls.len(), 3);

    assert_eq!(colls[0].name, "collection_management1");
    assert_eq!(colls[0].collection_type, CollectionType::Collection);
    assert_eq!(
        crate::bson_compat::serialize_to_document(&colls[0].options)
            .expect("serialization should succeed"),
        doc! {}
    );
    assert!(!colls[0].info.read_only);

    let coll2 = colls.remove(1);
    assert_eq!(coll2.name, "collection_management2");
    assert_eq!(coll2.collection_type, CollectionType::Collection);
    assert_eq!(coll2.options.capped, options.capped);
    assert_eq!(coll2.options.size, options.size);
    assert_eq!(coll2.options.validator, options.validator);
    assert_eq!(coll2.options.validation_action, options.validation_action);
    assert_eq!(coll2.options.validation_level, options.validation_level);
    assert_eq!(coll2.options.collation.unwrap().locale, collation.locale);
    assert_eq!(coll2.options.storage_engine, options.storage_engine);
    assert_eq!(
        coll2.options.index_option_defaults,
        options.index_option_defaults
    );
    assert!(!coll2.info.read_only);
    assert!(coll2.id_index.is_some());

    let coll3 = colls.remove(1);
    assert_eq!(coll3.name, "collection_management3");
    assert_eq!(coll3.collection_type, CollectionType::View);
    assert_eq!(coll3.options.view_on, view_options.view_on);
    assert_eq!(coll3.options.pipeline, view_options.pipeline);
    assert!(coll3.info.read_only);
    assert!(coll3.id_index.is_none());
}

#[tokio::test]
async fn db_aggregate() {
    let client = Client::for_test().await;
    let db = client.database("admin");

    let pipeline = vec![
        doc! {
          "$currentOp": {
            "allUsers": false,
            "idleConnections": false
          }
        },
        doc! {
          "$match": {
            "command.aggregate": {
              "$eq": 1
            }
          }
        },
        doc! {
          "$project": {
            "command": 1
          }
        },
        doc! {
          "$project": {
            "command.lsid": 0
          }
        },
    ];

    db.aggregate(pipeline)
        .await
        .expect("aggregate should succeed");
}

#[tokio::test]
async fn db_aggregate_disk_use() {
    let client = Client::for_test().await;
    let db = client.database("admin");

    let pipeline = vec![
        doc! {
          "$currentOp": {
            "allUsers": true,
            "idleConnections": true
          }
        },
        doc! {
          "$match": {
            "command.aggregate": {
              "$eq": 1
            }
          }
        },
        doc! {
          "$project": {
            "command": 1
          }
        },
        doc! {
          "$project": {
            "command.lsid": 0
          }
        },
    ];

    db.aggregate(pipeline)
        .allow_disk_use(true)
        .await
        .expect("aggregate with disk use should succeed");
}

#[tokio::test]
async fn create_index_options_defaults() {
    let defaults = IndexOptionDefaults {
        storage_engine: doc! { "wiredTiger": doc! {} },
    };
    index_option_defaults_test(Some(defaults), "create_index_options_defaults").await;
}

#[tokio::test]
async fn create_index_options_defaults_not_specified() {
    index_option_defaults_test(None, "create_index_options_defaults_not_specified").await;
}

async fn index_option_defaults_test(defaults: Option<IndexOptionDefaults>, name: &str) {
    let client = Client::for_test().monitor_events().await;
    let db = client.database(name);

    db.create_collection(name)
        .optional(defaults.clone(), |b, d| b.index_option_defaults(d))
        .await
        .unwrap();
    db.drop().await.unwrap();

    let events = client.events.get_command_started_events(&["create"]);
    assert_eq!(events.len(), 1);

    let event_defaults = match events[0].command.get_document("indexOptionDefaults") {
        Ok(defaults) => Some(IndexOptionDefaults {
            storage_engine: defaults.get_document("storageEngine").unwrap().clone(),
        }),
        Err(_) => None,
    };
    assert_eq!(event_defaults, defaults);
}

#[test]
fn deserialize_clustered_index_option_from_bool() {
    let options_doc = doc! { "clusteredIndex": true };
    let options: CreateCollectionOptions =
        crate::bson_compat::deserialize_from_document(options_doc).unwrap();
    let clustered_index = options
        .clustered_index
        .expect("deserialized options should include clustered_index");
    assert_eq!(clustered_index, ClusteredIndex::default());
}

#[tokio::test]
async fn clustered_index_list_collections() {
    if server_version_lt(5, 3).await {
        return;
    }

    let client = Client::for_test().await;
    let database = client.database("db");

    database
        .create_collection("clustered_index_collection")
        .clustered_index(ClusteredIndex::default())
        .await
        .unwrap();

    let collections = database
        .list_collections()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let clustered_index_collection = collections
        .iter()
        .find(|specification| specification.name == "clustered_index_collection")
        .unwrap();
    assert!(clustered_index_collection.options.clustered_index.is_some());
}

#[tokio::test]
async fn aggregate_with_generics() {
    if server_version_lt(5, 1).await {
        log_uncaptured(
            "skipping aggregate_with_generics: $documents agg stage only available on 5.1+",
        );
        return;
    }

    #[derive(Deserialize)]
    struct A {
        str: String,
    }

    let client = Client::for_test().await;
    let database = client.database("aggregate_with_generics");

    // The cursor returned will contain these documents
    let pipeline = vec![doc! { "$documents": [ { "str": "hi" } ] }];

    // Assert at compile-time that the default cursor returned is a Cursor<Document>
    let _: Cursor<Document> = database.aggregate(pipeline.clone()).await.unwrap();

    // Assert that data is properly deserialized when using with_type
    let mut cursor = database
        .aggregate(pipeline.clone())
        .with_type::<A>()
        .await
        .unwrap();
    assert!(cursor.advance().await.unwrap());
    assert_eq!(&cursor.deserialize_current().unwrap().str, "hi");

    // Assert that `with_type` can be used with an explicit session.
    let mut session = client.start_session().await.unwrap();
    let _ = database
        .aggregate(pipeline.clone())
        .session(&mut session)
        .with_type::<A>()
        .await
        .unwrap();
    let _ = database
        .aggregate(pipeline.clone())
        .with_type::<A>()
        .session(&mut session)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_run_command() {
    let client = Client::for_test().await;
    let database = client.database("db");

    // Test run_command with a Document input, returning a Document
    {
        let got = database.run_command(doc! {"ping": 1}).await.unwrap();
        assert_eq!(crate::bson_util::get_int(got.get("ok").unwrap()), Some(1));
    }

    // Test run_command with a RawDocumentBuf input, returning a Document
    {
        let mut cmd = RawDocumentBuf::new();
        cmd.append(cstr!("ping"), 1);
        let got = database.run_command(cmd).await.unwrap();
        assert_eq!(crate::bson_util::get_int(got.get("ok").unwrap()), Some(1));
    }

    // Test run_command with a Document input, returning a RawDocumentBuf (as_raw)
    {
        let got = database
            .run_command(doc! {"ping": 1})
            .as_raw()
            .await
            .unwrap();
        assert_eq!(got.get("ok").unwrap().and_then(|ok| ok.as_f64()), Some(1.0));
    }

    // Test run_command with a RawDocumentBuf input, returning a RawDocumentBuf (as_raw)
    {
        let mut cmd = RawDocumentBuf::new();
        cmd.append(cstr!("ping"), 1);
        let got = database.run_command(cmd).as_raw().await.unwrap();
        assert_eq!(got.get("ok").unwrap().and_then(|ok| ok.as_f64()), Some(1.0));
    }

    // Create a collection with a single document
    {
        let coll = database.collection("coll");
        coll.drop().await.expect("should drop");
        coll.insert_one(doc! {"foo": "bar"})
            .await
            .expect("should insert");
    }

    // Test run_cursor_command with a Document input, returning a Cursor
    {
        let cursor = database
            .run_cursor_command(doc! {"find": "coll", "filter": {}})
            .await
            .unwrap();
        let v: Vec<Result<Document>> = cursor.collect().await;
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].as_ref().unwrap().get_str("foo").unwrap(), "bar");
    }

    // Test run_cursor_command with a RawDocumentBuf input, returning a Cursor
    {
        let mut cmd = RawDocumentBuf::new();
        cmd.append(cstr!("find"), "coll");
        cmd.append(cstr!("filter"), RawDocumentBuf::new());

        let cursor = database.run_cursor_command(cmd).await.unwrap();
        let v: Vec<Result<Document>> = cursor.collect().await;
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].as_ref().unwrap().get_str("foo").unwrap(), "bar");
    }
}

#[test]
fn create_collection_options_deserialize() {
    let source = doc! {
        "capped": true,
        "size": 5253511168.0,
        "autoIndexId": false,
    };
    let _: CreateCollectionOptions = crate::bson_compat::deserialize_from_document(source).unwrap();
    let source = doc! {
        "capped": true,
        "autoIndexId": false,
    };
    let _: CreateCollectionOptions = crate::bson_compat::deserialize_from_document(source).unwrap();
}

#[tokio::test]
async fn period_in_db_name() {
    let client = Client::for_test().await;
    let coll = client.database("db.a").collection("coll");

    let error = coll.insert_one(doc! { "x": 1 }).await.unwrap_err();
    assert!(error.is_server_error());

    if server_version_gte(8, 0).await {
        let write_model = coll.insert_one_model(doc! { "x": 1 }).unwrap();
        let error = client.bulk_write(vec![write_model]).await.unwrap_err();
        assert!(matches!(*error.kind, ErrorKind::InvalidArgument { .. }));
    }
}

#[tokio::test]
async fn null_byte_in_db_name() {
    let client = Client::for_test().await;
    let coll = client.database("db\0a").collection("coll");

    let error = coll.insert_one(doc! { "x": 1 }).await.unwrap_err();
    assert!(error.is_server_error());

    if server_version_gte(8, 0).await {
        let write_model = coll.insert_one_model(doc! { "x": 1 }).unwrap();
        let error = client.bulk_write(vec![write_model]).await.unwrap_err();
        assert!(error.is_server_error());
    }
}

#[tokio::test]
async fn inherited_unacknowledged_write_concern_is_rejected() {
    let client = Client::for_test().await;
    let db = client.database_with_options(
        "inherited_unacknowledged_write_concern_is_rejected",
        DatabaseOptions::builder()
            .write_concern(WriteConcern::nodes(0))
            .build(),
    );
    let error = db
        .collection("inherited_unacknowledged_write_concern_is_rejected")
        .insert_one(doc! { "x": 1 })
        .await
        .unwrap_err();
    assert!(error.is_invalid_argument());
}
