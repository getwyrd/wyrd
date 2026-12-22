//! The **shared telemetry seam** (observability floor, proposal 0010 §"Scope
//! boundary" item 1; ADR-0011 telemetry-from-first-commit, ADR-0012 backend-agnostic
//! OpenTelemetry).
//!
//! This crate is the *extraction* of the custodian's M3 durability-plane seam
//! (proposal 0005 §"The durability plane") into a **backend-agnostic** crate that any
//! role can own — the custodian's durability plane today, and the server's
//! request-plane RED / capacity-plane admission signals (0010 items 4–5) next, without
//! forking a second export path (0010 invariant: *reuse, don't rebuild* the seam;
//! *no concrete telemetry backend leaks into a leaf crate*). It lives outside
//! `custodian` precisely so it is not anchored to one consumer.
//!
//! Telemetry is emitted through `tracing` bridged to OpenTelemetry
//! ([`tracing_opentelemetry::MetricsLayer`]) and **dual-exported** — over BOTH a
//! **Prometheus-scrapeable registry** (zero-dependency, the dev profile) **and**
//! **OTLP push** (production) — with **no backend hardcoded** (`0005:338-340`,
//! ADR-0012). The export surface is chosen by [`ExporterConfig`]; the SDK meter
//! provider fans the same meters out to whichever readers are wired.
//!
//! The dual-export *surfaces* are BINDING (ADR-0012); the **in-process assertion**
//! mechanism is ILLUSTRATIVE — at C4-verify the emitted metric is read back from the
//! Prometheus registry in-process ([`DurabilityTelemetry::gather_prometheus`]); a
//! live Prometheus scrape / OTLP collector run is supplementary evidence off-Check.

#![forbid(unsafe_code)]

use std::sync::{Arc, Weak};

use opentelemetry::metrics::noop::NoopMeterProvider;
use opentelemetry::metrics::{Meter, MeterProvider};
use opentelemetry::InstrumentationScope;
use opentelemetry_otlp::{MetricExporter, WithExportConfig};
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use prometheus::Encoder;
use tracing_opentelemetry::MetricsLayer;
use tracing_subscriber::layer::SubscriberExt;

/// The instrumentation scope name the durability-plane meters live under. Other
/// planes (request / capacity) attach their own scope through the same provider.
pub const SCOPE: &str = "wyrd.custodian";

/// Which export surface(s) the telemetry seam is wired to. **No backend is
/// hardcoded** (ADR-0012): the caller selects, and a deployment can run Prometheus
/// for dev, OTLP for production, or both.
#[derive(Debug, Clone)]
pub enum ExporterConfig {
    /// A Prometheus-scrapeable registry only (the zero-dependency dev profile).
    Prometheus,
    /// OTLP push to `endpoint` only (production).
    Otlp {
        /// The OTLP collector endpoint (e.g. `http://127.0.0.1:4317`).
        endpoint: String,
    },
    /// Both surfaces at once — a Prometheus registry **and** OTLP push.
    Both {
        /// The OTLP collector endpoint for the push surface.
        otlp_endpoint: String,
    },
}

impl ExporterConfig {
    fn wants_prometheus(&self) -> bool {
        matches!(
            self,
            ExporterConfig::Prometheus | ExporterConfig::Both { .. }
        )
    }

    fn otlp_endpoint(&self) -> Option<&str> {
        match self {
            ExporterConfig::Otlp { endpoint } => Some(endpoint),
            ExporterConfig::Both { otlp_endpoint } => Some(otlp_endpoint),
            ExporterConfig::Prometheus => None,
        }
    }
}

/// The telemetry handle: an OpenTelemetry [`SdkMeterProvider`] wired to the configured
/// export surface(s), plus the Prometheus registry (when a Prometheus surface is
/// configured) for in-process read-back. Named `DurabilityTelemetry` for the M3
/// consumer it was extracted from; the request/capacity planes share the same handle.
///
/// **These handles are the provider's only owners (#1264).** Every clone shares one provider,
/// and the last clone to drop releases it. A [`metrics_layer`](Self::metrics_layer) bridge
/// holds a [`WeakMeterProvider`] instead, so neither the layer nor any `tracing` dispatch built
/// over it keeps the provider alive or releases it.
///
/// The release runs on two threads (`opentelemetry_sdk` 0.33.1). The thread that drops the last
/// handle logs `MeterProvider.Drop`, shuts every reader down, then logs
/// `MeterProvider.Drop.ShutdownCompleted` or `.ShutdownFailed`, all through its own current
/// subscriber (`SdkMeterProviderInner::drop`). The Prometheus reader shuts down inline. The OTLP
/// reader does not. It hands the final export and the exporter's shutdown to its own
/// `OpenTelemetry.Metrics.PeriodicReader` thread, which logs them, an export failure included,
/// through the process-global subscriber. The dropping thread waits at most 5 s for that thread's
/// answer (`PeriodicReader::shutdown`). After that it logs `ShutdownFailed` and the drop returns,
/// while the final export may still be in flight.
///
/// That split keeps the release out of `tracing`'s dispatcher registry. `tracing-core` 0.1.36
/// drops dispatch handles while it holds the registry lock. To rebuild callsite interest it
/// upgrades every registered dispatch to a temporary handle, and if another thread drops its own
/// handle meanwhile, the temporary is the last one (tokio-rs/tracing#3269, #3644). Releasing a
/// provider logs through `tracing`, and the first event from a callsite registers it under that
/// same lock. So a release that ran in that drop waited forever on a lock its own thread held. A
/// dispatch can still be dropped there, but dropping one no longer releases anything. Neither
/// releasing thread holds the lock. One is the caller's, and `tracing` never holds or drops a
/// `DurabilityTelemetry`, because it is not a subscriber. The other is the SDK's reader thread.
/// So a callsite that fires for the first time on either thread registers without waiting on
/// itself. That covers an OTLP export failure no earlier release fired. Keep the handle out of
/// any layer, and hold it beside the dispatch.
#[derive(Clone)]
pub struct DurabilityTelemetry {
    /// The provider's only owning references. The `SdkMeterProvider` is never cloned out of the
    /// `Arc`, because a clone would be a second owner, and its drop could release the provider.
    provider: Arc<SdkMeterProvider>,
    registry: Option<prometheus::Registry>,
}

impl DurabilityTelemetry {
    /// Build the telemetry seam against `config`, wiring the selected export surfaces.
    /// Constructing the OTLP exporter must run inside a Tokio runtime (the tonic
    /// transport is built there).
    pub fn new(config: ExporterConfig) -> Result<Self, TelemetryError> {
        let mut builder = SdkMeterProvider::builder();
        let mut registry = None;

        if config.wants_prometheus() {
            let reg = prometheus::Registry::new();
            let exporter = opentelemetry_prometheus::exporter()
                .with_registry(reg.clone())
                .build()
                .map_err(|e| TelemetryError::Prometheus(e.to_string()))?;
            builder = builder.with_reader(exporter);
            registry = Some(reg);
        }

        if let Some(endpoint) = config.otlp_endpoint() {
            let exporter = MetricExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint.to_owned())
                .build()
                .map_err(|e| TelemetryError::Otlp(e.to_string()))?;
            let reader = PeriodicReader::builder(exporter).build();
            builder = builder.with_reader(reader);
        }

        Ok(Self {
            provider: Arc::new(builder.build()),
            registry,
        })
    }

    /// The OpenTelemetry meter — the instrument factory for the durability metrics.
    pub fn meter(&self) -> Meter {
        self.provider.meter(SCOPE)
    }

    /// The `tracing` → OpenTelemetry **metrics** bridge layer. Install it on a
    /// `tracing` subscriber so a `tracing` metric event (e.g.
    /// `monotonic_counter.custodian_active = 1`) becomes an OTel counter, dual-
    /// exported through this provider's readers.
    ///
    /// The layer records into this handle's provider but does not keep it alive (#1264). It
    /// exports while any clone of this handle lives. After the last clone is dropped, it records
    /// into a released provider, which exports nothing. So hold a handle for as long as the
    /// layer's metrics must reach an export surface, as every role does for its whole life.
    pub fn metrics_layer<S>(&self) -> MetricsLayer<S, WeakMeterProvider>
    where
        S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
    {
        MetricsLayer::new(WeakMeterProvider(Arc::downgrade(&self.provider)))
    }

    /// A **metrics-only** `tracing` [`Dispatch`](tracing::Dispatch) over this handle's
    /// bridge — the sink a *server* role hands to instrumentation running in tasks the
    /// role does not own.
    ///
    /// [`metrics_layer`](Self::metrics_layer) is composed into a role's own subscriber when
    /// the role drives the instrumented code itself: the custodian wraps each reconciliation
    /// pass in one scoped dispatch (`crates/server/src/custodian.rs:310`), and a scoped
    /// dispatch is a thread-local that a pass inherits because the pass *is* the task. A
    /// server role cannot do that. `tonic` and `axum` `tokio::spawn` a task **per
    /// connection** (`tonic-0.14.6` `src/transport/server/mod.rs:925`), and a spawned task
    /// does not inherit the spawner's scoped dispatch — so a `with_subscriber` around the
    /// serve future would reach no handler, and the request/capacity planes would emit into
    /// whatever global subscriber happened to be installed. Instead they **carry** this
    /// dispatch and enter it around each (synchronous) metric emission, which works from any
    /// task and keeps each server's telemetry its own — the same per-provider isolation the
    /// custodian's read-back tests rely on.
    ///
    /// It is metrics-**only** on purpose, and that is the difference from
    /// `CustodianService::with_logging`'s log+metrics dispatch. That one is *current* for a
    /// whole pass, so it must carry the log layers or it would swallow the pass's audit
    /// lines. This one is current for exactly one `tracing` metric event, so composing a
    /// `fmt` layer in would only echo every metric onto stderr as a second log row — one
    /// extra line per request on a hot path. Everything else a role logs keeps going to the
    /// process-global subscriber (#527), untouched.
    ///
    /// Like the [`metrics_layer`](Self::metrics_layer) it carries, the dispatch does not keep
    /// the provider alive. Hold this handle for as long as the dispatch must export.
    pub fn metrics_dispatch(&self) -> tracing::Dispatch {
        tracing::Dispatch::new(tracing_subscriber::registry().with(self.metrics_layer()))
    }

    /// Force the meter provider to flush its readers (collect + export). Returns the
    /// first flush error, if any.
    pub fn flush(&self) -> Result<(), TelemetryError> {
        self.provider
            .force_flush()
            .map_err(|e| TelemetryError::Flush(e.to_string()))
    }

    /// Read the Prometheus surface back **in-process** — the metric families encoded
    /// in the Prometheus text exposition format, or `None` when no Prometheus surface
    /// is configured. This is the ILLUSTRATIVE in-process assertion seam; a live
    /// scrape is supplementary off-Check evidence.
    pub fn gather_prometheus(&self) -> Option<String> {
        let registry = self.registry.as_ref()?;
        let metric_families = registry.gather();
        let mut buf = Vec::new();
        let encoder = prometheus::TextEncoder::new();
        encoder.encode(&metric_families, &mut buf).ok()?;
        String::from_utf8(buf).ok()
    }
}

/// The provider handle a [`metrics_layer`](DurabilityTelemetry::metrics_layer) carries. It
/// makes meters from the provider while a [`DurabilityTelemetry`] handle keeps it alive. It owns
/// nothing, so dropping the layer, or a dispatch the layer is composed into, never releases the
/// provider (#1264).
#[derive(Clone, Debug)]
pub struct WeakMeterProvider(Weak<SdkMeterProvider>);

impl MeterProvider for WeakMeterProvider {
    /// A meter from the live provider. `tracing-opentelemetry` calls this once, from
    /// `MetricsLayer::new`, while [`metrics_layer`](DurabilityTelemetry::metrics_layer) holds a
    /// handle. So the owner it upgrades to here is never the last one. Once the provider is
    /// released, the answer is a no-op meter, as the SDK gives for a provider it has shut down.
    fn meter_with_scope(&self, scope: InstrumentationScope) -> Meter {
        match self.0.upgrade() {
            Some(provider) => provider.meter_with_scope(scope),
            None => NoopMeterProvider::new().meter_with_scope(scope),
        }
    }
}

/// Errors raised while wiring or flushing the telemetry seam.
#[derive(Debug, Clone)]
pub enum TelemetryError {
    /// The Prometheus exporter could not be built.
    Prometheus(String),
    /// The OTLP exporter could not be built.
    Otlp(String),
    /// A force-flush of the readers failed.
    Flush(String),
}

impl std::fmt::Display for TelemetryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TelemetryError::Prometheus(e) => write!(f, "prometheus exporter: {e}"),
            TelemetryError::Otlp(e) => write!(f, "otlp exporter: {e}"),
            TelemetryError::Flush(e) => write!(f, "telemetry flush: {e}"),
        }
    }
}

impl std::error::Error for TelemetryError {}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use tracing_subscriber::layer::{Context, Layer};

    use super::*;

    /// Passes on the names of the OpenTelemetry crates' own log events.
    struct SdkEvents(mpsc::Sender<&'static str>);

    impl<S: tracing::Subscriber> Layer<S> for SdkEvents {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            if event.metadata().target().starts_with("opentelemetry") {
                let _ = self.0.send(event.metadata().name());
            }
        }
    }

    /// The OpenTelemetry log events `run` emitted on this thread. A Prometheus provider's
    /// release logs all of its lines here, on the thread that drops its last handle. An OTLP
    /// reader logs its final export on a thread of its own, which this does not see.
    fn sdk_events_during(run: impl FnOnce()) -> Vec<&'static str> {
        let (tx, rx) = mpsc::channel();
        let recorder = tracing::Dispatch::new(tracing_subscriber::registry().with(SdkEvents(tx)));
        tracing::dispatcher::with_default(&recorder, run);
        rx.try_iter().collect()
    }

    /// The forced race under the dispatcher lock is in `tests/meter_drop_under_dispatch_rebuild.rs`.
    /// This pins the ownership that makes it safe. A dispatch never releases the provider, even
    /// when it outlives every handle. The last handle does, and for this Prometheus provider the
    /// release completes before its drop returns.
    #[test]
    fn only_the_last_telemetry_handle_releases_the_provider() {
        let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
        let spare = telemetry.clone();
        let dispatch = telemetry.metrics_dispatch();
        let composed =
            tracing::Dispatch::new(tracing_subscriber::registry().with(telemetry.metrics_layer()));
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::info!(monotonic_counter.weak_layer_probe = 2_u64);
        });
        let exposition = telemetry.gather_prometheus().expect("prometheus surface");
        assert!(
            exposition.contains("weak_layer_probe"),
            "the bridge did not record into the handle's provider:\n{exposition}"
        );

        let seen = sdk_events_during(|| drop(spare));
        assert!(
            seen.is_empty(),
            "a handle that was not the last released the provider: {seen:?}"
        );

        let seen = sdk_events_during(|| drop(telemetry));
        assert!(
            seen.contains(&"MeterProvider.Drop")
                && seen.contains(&"MeterProvider.Drop.ShutdownCompleted"),
            "the last handle's drop did not release the provider before returning, with two \
             dispatches still alive; SDK events seen: {seen:?}"
        );

        let seen = sdk_events_during(|| {
            drop(dispatch);
            drop(composed);
        });
        assert!(
            seen.is_empty(),
            "dropping a dispatch ran the SDK's release: {seen:?}"
        );
    }

    /// Asked for a meter after the release, the layer's handle does not revive the provider:
    /// it answers with a no-op meter, and nothing of the SDK's runs.
    #[test]
    fn a_released_provider_answers_with_a_no_op_meter() {
        let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
        let handle = WeakMeterProvider(Arc::downgrade(&telemetry.provider));
        drop(telemetry);

        let seen = sdk_events_during(|| {
            let counter = handle.meter(SCOPE).u64_counter("after_release").build();
            counter.add(1, &[]);
        });
        assert!(
            seen.contains(&"NoopMeterProvider.MeterCreation"),
            "the released provider's handle did not answer with a no-op meter: {seen:?}"
        );
        assert!(
            !seen.iter().any(|name| name.starts_with("MeterProvider.")),
            "the released provider's handle ran the SDK's provider code: {seen:?}"
        );
    }
}
