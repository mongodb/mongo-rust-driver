use std::collections::HashMap;
#[cfg(feature = "tracing-unstable")]
use std::sync::{Arc, Mutex};

use opentelemetry::SpanId;
use opentelemetry_sdk::trace::{
    BatchSpanProcessor,
    InMemorySpanExporter,
    InMemorySpanExporterBuilder,
    SdkTracerProvider,
    SpanData,
};
use serde::Deserialize;

use crate::{
    bson::{doc, Bson, Document},
    test::spec::unified_runner::{results_match, EntityMap, TestRunner},
};

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ObserveTracingMessages {
    pub(crate) enable_command_payload: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExpectedTracingMessages {
    client: String,
    ignore_extra_spans: Option<bool>,
    spans: Vec<ExpectedSpan>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExpectedSpan {
    name: String,
    attributes: Document,
    #[serde(default)]
    nested: Vec<ExpectedSpan>,
}

#[derive(Clone, Debug)]
pub(crate) struct ClientTracing {
    exporter: InMemorySpanExporter,
    provider: SdkTracerProvider,
}

impl ClientTracing {
    pub(crate) fn new(observe: &ObserveTracingMessages) -> (Self, super::OpentelemetryOptions) {
        let exporter = InMemorySpanExporterBuilder::new().build();
        let provider = SdkTracerProvider::builder()
            .with_span_processor(BatchSpanProcessor::builder(exporter.clone()).build())
            .build();
        let mut options = super::OpentelemetryOptions::builder()
            .enabled(true)
            .tracer_provider(provider.clone())
            .build();
        if observe.enable_command_payload.unwrap_or(false) {
            options.query_text_max_length = Some(1000);
        }
        (Self { exporter, provider }, options)
    }

    /// Parent ID -> [Span].  Root spans are parented by `SpanId::INVALID`.
    pub(crate) fn get_spans(&self) -> HashMap<SpanId, Vec<SpanData>> {
        self.provider.force_flush().unwrap();
        let mut spans = HashMap::<SpanId, Vec<SpanData>>::new();
        for span in self.exporter.get_finished_spans().unwrap() {
            spans.entry(span.parent_span_id).or_default().push(span);
        }
        spans
    }
}

impl TestRunner {
    pub(crate) async fn match_spans(
        &self,
        expected: &ExpectedTracingMessages,
    ) -> Result<(), String> {
        let client_tracing = self.get_client(&expected.client).await.tracing.unwrap();
        let spans = client_tracing.get_spans();

        let entities = self.entities.read().await;
        Matcher {
            spans: &spans,
            entities: &entities,
            ignore_extra: expected.ignore_extra_spans.unwrap_or(false),
        }
        .match_span_slice(spans.get(&SpanId::INVALID).unwrap(), &expected.spans)?;

        Ok(())
    }
}

struct Matcher<'a> {
    spans: &'a HashMap<SpanId, Vec<SpanData>>,
    entities: &'a EntityMap,
    ignore_extra: bool,
}

impl<'a> Matcher<'a> {
    fn match_span_slice(
        &self,
        actual: &[SpanData],
        expected: &[ExpectedSpan],
    ) -> Result<(), String> {
        let err_suffix = || format!("actual:\n{:#?}\n\nexpected:\n{:#?}", actual, expected);
        if self.ignore_extra {
            if actual.len() < expected.len() {
                return Err(format!(
                    "expected at least {} spans, got {}\n{}",
                    expected.len(),
                    actual.len(),
                    err_suffix(),
                ));
            }
            let mut actual = actual;
            let mut expected = expected;
            while let Some((exp_span, rest)) = expected.split_first() {
                expected = rest;
                let act_span = loop {
                    let Some((span, rest)) = actual.split_first() else {
                        return Err(format!(
                            "no span found with name {:?}\n{}",
                            exp_span.name,
                            err_suffix(),
                        ));
                    };
                    actual = rest;
                    if span.name == exp_span.name {
                        break span;
                    }
                };
                self.match_span(act_span, exp_span)?;
            }
        } else {
            if actual.len() != expected.len() {
                return Err(format!(
                    "expected exactly {} spans, got {}\n{}",
                    expected.len(),
                    actual.len(),
                    err_suffix(),
                ));
            }

            for (act_span, exp_span) in actual.iter().zip(expected) {
                self.match_span(act_span, exp_span)?;
            }
        }

        Ok(())
    }

    fn match_span(&self, actual: &SpanData, expected: &ExpectedSpan) -> Result<(), String> {
        let err_suffix = || format!("actual:\n{:#?}\nexpected:\n{:#?}", actual, expected);
        if expected.name != actual.name {
            return Err(format!(
                "expected name {:?}, got {:?}\n{}",
                expected.name,
                actual.name,
                err_suffix(),
            ));
        }
        let mut actual_attrs = doc! {};
        for kv in &actual.attributes {
            let key = kv.key.as_str();
            let value = match key {
                "db.mongodb.lsid" => match &kv.value {
                    opentelemetry::Value::String(s) => {
                        let doc: Bson = serde_json::from_str::<serde_json::Value>(s.as_str())
                            .map_err(|e| format!("serde_json error: {}", e))?
                            .try_into()
                            .map_err(|e| format!("json value error: {}", e))?;
                        doc
                    }
                    _ => return Err(format!("unexpected type for {:?}: {:?}", key, kv.value)),
                },
                _ => value_to_bson(&kv.value)?,
            };
            actual_attrs.insert(key, value);
        }
        for (k, expected_v) in &expected.attributes {
            if let Err(e) =
                results_match(actual_attrs.get(k), expected_v, false, Some(self.entities))
            {
                return Err(format!("span attribute {}: {}\n{}", k, e, err_suffix()));
            }
        }

        let actual_nested = self
            .spans
            .get(&actual.span_context.span_id())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        self.match_span_slice(actual_nested, &expected.nested)?;

        Ok(())
    }
}

fn value_to_bson(val: &opentelemetry::Value) -> Result<Bson, String> {
    use opentelemetry::{Array, Value};
    Ok(match val {
        Value::Bool(b) => Bson::Boolean(*b),
        Value::I64(i) => Bson::Int64(*i),
        Value::F64(f) => Bson::Double(*f),
        Value::String(sv) => Bson::String(sv.as_str().to_owned()),
        Value::Array(array) => match array {
            Array::Bool(items) => items.into(),
            Array::I64(items) => items.into(),
            Array::F64(items) => items.into(),
            Array::String(items) => items.iter().map(|i| i.as_str()).collect::<Vec<_>>().into(),
            _ => return Err(format!("unhandled opentelemetry array {:?}", array)),
        },
        _ => return Err(format!("unhandled opentelemetry value {:?}", val)),
    })
}

/// Captures the driver's log messages via a `opentelemetry-appender-tracing` bridge.
///
/// The subscriber is installed globally, and once per process.  Tests using it must therefore not
/// run concurrently with each other and must not run in a process that also installs another global
/// subscriber.
#[cfg(feature = "tracing-unstable")]
pub(crate) struct LogCapture {
    state: &'static LogCaptureState,
    /// If set, only messages from the client with this topology id are returned.
    topology_id: Mutex<Option<String>>,
}

#[cfg(feature = "tracing-unstable")]
struct LogCaptureState {
    records: Arc<Mutex<Vec<opentelemetry_sdk::logs::SdkLogRecord>>>,
    targets: Arc<std::sync::RwLock<Vec<String>>>,
    _provider: opentelemetry_sdk::logs::SdkLoggerProvider,
}

#[cfg(feature = "tracing-unstable")]
static LOG_CAPTURE_STATE: std::sync::LazyLock<LogCaptureState> = std::sync::LazyLock::new(|| {
    use opentelemetry_sdk::logs::SdkLoggerProvider;
    use tracing_subscriber::{filter::dynamic_filter_fn, layer::SubscriberExt, Layer};

    let records = Arc::new(Mutex::new(Vec::new()));
    let targets = Arc::new(std::sync::RwLock::new(Vec::<String>::new()));
    let provider = SdkLoggerProvider::builder()
        .with_log_processor(RecordingProcessor(records.clone()))
        .build();
    let filter_targets = targets.clone();
    // The enabled targets change over time, so the filter must be re-evaluated for every event
    // rather than having its result cached per callsite (which `filter_fn` would do).
    let filter = dynamic_filter_fn(move |metadata, _cx| {
        metadata.level() <= &tracing::Level::DEBUG
            && filter_targets
                .read()
                .unwrap()
                .iter()
                .any(|t| t == metadata.target())
    });
    let layer = opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(&provider)
        .with_filter(filter);
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(layer))
        .expect("setting global default tracing subscriber failed");
    LogCaptureState {
        records,
        targets,
        _provider: provider,
    }
});

#[cfg(feature = "tracing-unstable")]
#[derive(Debug, Clone)]
pub(crate) struct CapturedLog {
    pub(crate) message: String,
    pub(crate) attributes: HashMap<String, String>,
    pub(crate) span: Option<(opentelemetry::TraceId, SpanId)>,
}

#[cfg(feature = "tracing-unstable")]
impl LogCapture {
    /// Start capturing messages for the given tracing targets at `debug` level, discarding
    /// anything captured previously.
    pub(crate) fn new(targets: &[&str]) -> Self {
        let state = &*LOG_CAPTURE_STATE;
        state.records.lock().unwrap().clear();
        *state.targets.write().unwrap() = targets.iter().map(|t| t.to_string()).collect();
        Self {
            state,
            topology_id: Mutex::new(None),
        }
    }

    /// Restrict the returned logs to those from the given client.
    pub(crate) fn only_client(&self, client: &crate::Client) {
        *self.topology_id.lock().unwrap() = Some(client.topology().id.to_hex());
    }

    /// Discard everything captured so far.
    pub(crate) fn clear(&self) {
        self.state.records.lock().unwrap().clear();
    }

    /// Polls until `done` returns true for the captured logs, or the timeout elapses; returns the
    /// captured logs either way.
    pub(crate) async fn wait_for(
        &self,
        timeout: std::time::Duration,
        done: impl Fn(&[CapturedLog]) -> bool,
    ) -> Vec<CapturedLog> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let logs = self.logs();
            if done(&logs) || std::time::Instant::now() >= deadline {
                return logs;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    pub(crate) fn logs(&self) -> Vec<CapturedLog> {
        use opentelemetry::logs::AnyValue;
        let to_string = |v: &AnyValue| match v {
            AnyValue::String(s) => s.as_str().to_owned(),
            other => format!("{other:?}"),
        };
        let records = self.state.records.lock().unwrap().clone();
        let topology_id = self.topology_id.lock().unwrap().clone();
        records
            .into_iter()
            .map(|record| CapturedLog {
                message: record.body().map(to_string).unwrap_or_default(),
                attributes: record
                    .attributes_iter()
                    .map(|(k, v)| (k.as_str().to_owned(), to_string(v)))
                    .collect(),
                span: record.trace_context().map(|tc| (tc.trace_id, tc.span_id)),
            })
            .filter(|log| {
                topology_id
                    .as_ref()
                    .is_none_or(|id| log.attributes.get("topologyId") == Some(id))
            })
            .collect()
    }
}

#[cfg(feature = "tracing-unstable")]
#[derive(Debug)]
struct RecordingProcessor(Arc<Mutex<Vec<opentelemetry_sdk::logs::SdkLogRecord>>>);

#[cfg(feature = "tracing-unstable")]
impl opentelemetry_sdk::logs::LogProcessor for RecordingProcessor {
    fn emit(
        &self,
        record: &mut opentelemetry_sdk::logs::SdkLogRecord,
        _instrumentation: &opentelemetry::InstrumentationScope,
    ) {
        self.0.lock().unwrap().push(record.clone());
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(
        &self,
        _timeout: std::time::Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        Ok(())
    }
}

#[cfg(feature = "tracing-unstable")]
impl Drop for LogCapture {
    fn drop(&mut self) {
        self.state.targets.write().unwrap().clear();
    }
}
