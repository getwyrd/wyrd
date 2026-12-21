//! A meter provider's last release must not run inside `tracing`'s dispatcher registry (#1264).
//!
//! `tracing-core` 0.1.36 holds its dispatcher-list lock while it rebuilds callsite interest, and
//! inside that rebuild it upgrades every registered dispatch to a temporary handle (`callsite.rs`,
//! `register_dispatch` and `Rebuilder::for_each`). If another thread drops its own handle
//! meanwhile, the temporary is the last one, and dropping it drops every layer of that dispatch
//! under the lock. If one of those layers is the last owner of a meter provider, the OpenTelemetry
//! SDK logs as the provider goes (`MeterProvider.Drop`, then its shutdown lines). The first time
//! such a callsite fires in a process it registers itself, which takes the same lock for reading.
//! The thread then waits on itself, and every thread that touches `tracing` queues behind it.
//!
//! A random create/drop loop practically never hits that window, so this test forces it. A `Gate`
//! layer parks the registering thread inside the rebuild, holding the temporary, while a second
//! thread drops the last user-held handle to the dispatch the provider's bridge is composed into.
//! The gate then lets the rebuild go on, and the temporary goes last, under the lock. The
//! registration must come back, and the provider must still be released completely: the SDK's
//! drop lines have to arrive.
//!
//! The race runs in a child process: this binary, re-run on this one test with [`SCENARIO_ENV`]
//! set. A deadlocked thread never sees a panic, so the child's watchdog ends the child with
//! `process::exit`. The parent never touches the race and turns that exit into an ordinary test
//! failure. The child is also the only process the race runs in, and nothing in it drops a
//! provider first. An earlier drop would register the drop callsites, and then a release under
//! the lock would take no lock and pass for the wrong reason.

#![forbid(unsafe_code)]

use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{mpsc, Arc, Barrier, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use tracing::subscriber::Interest;
use tracing::{Dispatch, Event, Metadata, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use wyrd_telemetry::{DurabilityTelemetry, ExporterConfig};

/// Set in the child process, which runs the race instead of supervising it.
const SCENARIO_ENV: &str = "WYRD_TELEMETRY_1264_SCENARIO";

/// This test's own name, so the child can be told to run it alone.
const TEST_NAME: &str = "a_provider_release_inside_a_dispatcher_rebuild_does_not_deadlock";

/// The child prints this once every check has passed. The parent requires it, so a child that
/// ran no test at all (a renamed test the filter no longer matches) cannot pass.
const SCENARIO_DONE: &str = "meter-drop race: registration returned, provider released";

/// How long the child's registration may take before its watchdog calls it a deadlock. A healthy
/// registration returns in milliseconds.
///
/// This and the two bounds below are read on the std monotonic clock (`Instant`, `recv_timeout`).
/// They decide only when the test stops waiting, never a correctness lifecycle (ADR-0009).
const WATCHDOG: Duration = Duration::from_secs(5);

/// How long the parent waits for the child, a backstop behind the child's own watchdog.
const CHILD_DEADLINE: Duration = Duration::from_secs(10);

/// How long, once the registration is back, the provider's release may still take to finish.
const RELEASE_WAIT: Duration = Duration::from_secs(2);

/// The SDK's first and last line when it drops a provider (`opentelemetry_sdk` 0.33.1,
/// `SdkMeterProviderInner::drop`).
const DROP_STARTED: &str = "MeterProvider.Drop";
const DROP_COMPLETED: &str = "MeterProvider.Drop.ShutdownCompleted";

/// Where the race got to, so the watchdog can say which step hung.
const STAGE_SETUP: u8 = 0;
const STAGE_REGISTERING: u8 = 1;
const STAGE_GATE_ENTERED: u8 = 2;
const STAGE_LAST_HANDLE_DROPPED: u8 = 3;
const STAGE_REGISTERED: u8 = 4;

#[test]
fn a_provider_release_inside_a_dispatcher_rebuild_does_not_deadlock() {
    if std::env::var_os(SCENARIO_ENV).is_some() {
        race();
        return;
    }

    let mut child = Command::new(std::env::current_exe().expect("this test binary"))
        .args([TEST_NAME, "--exact", "--nocapture", "--test-threads=1"])
        .env(SCENARIO_ENV, "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("re-run this test in a child process");
    let deadline = Instant::now() + CHILD_DEADLINE;
    let status = loop {
        if let Some(status) = child.try_wait().expect("the child's status") {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            break None;
        }
        thread::sleep(Duration::from_millis(20));
    };
    let output = child.wait_with_output().expect("the child's output");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    // Indented, so the child's own libtest summary is not read as this binary's.
    let report: String = stdout
        .lines()
        .chain(stderr.lines())
        .map(|line| format!("    | {line}\n"))
        .collect();
    match status {
        Some(status) if status.success() => assert!(
            stdout.contains(SCENARIO_DONE),
            "the child exited cleanly without running the race:\n{report}"
        ),
        Some(status) => panic!("the race failed in its child process ({status}):\n{report}"),
        None => panic!(
            "the race's child process was still running after {CHILD_DEADLINE:?} and was \
             killed:\n{report}"
        ),
    }
}

/// State shared by the gate, the registering thread and the dropping thread.
struct Shared {
    /// Set by the registering thread just before it registers. The gate parks the first rebuild
    /// call that sees it set, and clears it.
    armed: AtomicBool,
    /// The gate and the dropping thread meet here once the gate holds the rebuild.
    entered: Barrier,
    /// They meet again once the dropping thread has dropped its handle.
    dropped: Barrier,
    /// True while the registering thread is inside `Dispatch::new`.
    registering: AtomicBool,
    /// Which thread dropped the gate, and whether that thread was inside `Dispatch::new` then.
    gate_dropped: Mutex<Option<(ThreadId, bool)>>,
    stage: AtomicU8,
}

/// A layer that, once armed, holds the dispatcher rebuild until the last user-held handle to its
/// own dispatch is gone. It sits beside the metrics bridge in one subscriber, so it is dropped in
/// the same drop as the bridge, and its `Drop` records where that happened.
struct Gate(Arc<Shared>);

impl<S: Subscriber> Layer<S> for Gate {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        if self.0.armed.swap(false, Ordering::SeqCst) {
            self.0.stage.store(STAGE_GATE_ENTERED, Ordering::SeqCst);
            self.0.entered.wait();
            self.0.dropped.wait();
        }
        Interest::always()
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        let here = (
            thread::current().id(),
            self.0.registering.load(Ordering::SeqCst),
        );
        if let Ok(mut slot) = self.0.gate_dropped.lock() {
            *slot = Some(here);
        }
    }
}

/// Passes on the names of the OpenTelemetry SDK's own log events.
struct SdkEvents(mpsc::Sender<&'static str>);

impl<S: Subscriber> Layer<S> for SdkEvents {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        if event.metadata().target().starts_with("opentelemetry") {
            let _ = self.0.send(event.metadata().name());
        }
    }
}

/// The race itself, run alone in the child process.
fn race() {
    let shared = Arc::new(Shared {
        armed: AtomicBool::new(false),
        entered: Barrier::new(2),
        dropped: Barrier::new(2),
        registering: AtomicBool::new(false),
        gate_dropped: Mutex::new(None),
        stage: AtomicU8::new(STAGE_SETUP),
    });

    // The watchdog. It exits the process: a deadlocked thread never observes a panic.
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let watched = Arc::clone(&shared);
    let watchdog = thread::spawn(move || {
        if done_rx.recv_timeout(WATCHDOG).is_err() {
            let stage = match watched.stage.load(Ordering::SeqCst) {
                STAGE_SETUP => "setting up",
                STAGE_REGISTERING => "registering, the gate not yet entered",
                STAGE_GATE_ENTERED => "the gate holds the rebuild, the handle not yet dropped",
                STAGE_LAST_HANDLE_DROPPED => {
                    "the last user handle is dropped and the registration never returned: the \
                     meter provider was released under the dispatcher lock and deadlocked"
                }
                _ => "registered, but the race did not finish",
            };
            // Straight to the handle, past libtest's capture.
            let _ = writeln!(
                std::io::stderr(),
                "watchdog: no progress after {WATCHDOG:?} ({stage})"
            );
            std::process::exit(1);
        }
    });

    // The SDK's own log lines, from whichever thread releases the provider: no thread here has a
    // scoped default while it could, so the global one sees them all.
    let (sdk_tx, sdk_rx) = mpsc::channel();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(SdkEvents(sdk_tx)))
        .expect("the race's process installs the only global subscriber");

    // 1. A real provider, bridged into a dispatch next to the gate. One metric event under the
    //    dispatch registers a callsite, so the rebuild below has one to visit, and proves the
    //    bridge records into this provider.
    let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
    let d1 = Dispatch::new(
        tracing_subscriber::registry()
            .with(telemetry.metrics_layer())
            .with(Gate(Arc::clone(&shared))),
    );
    tracing::dispatcher::with_default(&d1, || {
        tracing::info!(monotonic_counter.meter_drop_probe = 1_u64);
    });
    let exposition = telemetry.gather_prometheus().expect("prometheus surface");
    assert!(
        exposition.contains("meter_drop_probe"),
        "the bridge did not record into the provider:\n{exposition}"
    );
    // The handle goes first; the dispatch outlives it.
    drop(telemetry);

    // 2. Another thread owns the dispatch. It drops it while the gate holds the rebuild.
    let dropper_shared = Arc::clone(&shared);
    let dropper = thread::spawn(move || {
        dropper_shared.entered.wait();
        drop(d1);
        dropper_shared
            .stage
            .store(STAGE_LAST_HANDLE_DROPPED, Ordering::SeqCst);
        dropper_shared.dropped.wait();
    });

    // 3. Register a new dispatch. The rebuild upgrades `d1` to a temporary, the gate parks it,
    //    the other thread drops `d1`, and the temporary is dropped last, under the lock.
    shared.stage.store(STAGE_REGISTERING, Ordering::SeqCst);
    shared.registering.store(true, Ordering::SeqCst);
    shared.armed.store(true, Ordering::SeqCst);
    let _d2 = Dispatch::new(tracing_subscriber::registry());
    shared.registering.store(false, Ordering::SeqCst);
    shared.stage.store(STAGE_REGISTERED, Ordering::SeqCst);

    dropper.join().expect("dropping thread");
    let _ = done_tx.send(());
    watchdog.join().expect("watchdog");

    // The forced timing happened: the subscriber holding the bridge was dropped by this thread
    // from inside `Dispatch::new`, under the dispatcher lock.
    let gate_dropped = *shared.gate_dropped.lock().expect("gate record");
    assert_eq!(
        gate_dropped,
        Some((thread::current().id(), true)),
        "the dispatch was not dropped inside the registration, so the race was not forced"
    );

    // And the provider was not leaked to get there: its release ran to the end.
    let deadline = Instant::now() + RELEASE_WAIT;
    let mut seen = Vec::new();
    while !seen.contains(&DROP_COMPLETED) {
        match sdk_rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(name) => seen.push(name),
            Err(_) => break,
        }
    }
    assert!(
        seen.contains(&DROP_STARTED) && seen.contains(&DROP_COMPLETED),
        "the provider's release did not finish within {RELEASE_WAIT:?} of the registration; \
         SDK events seen: {seen:?}"
    );

    println!("{SCENARIO_DONE}");
}
