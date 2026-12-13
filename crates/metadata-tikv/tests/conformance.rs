//! Drives the **shared** `MetadataStore` trait-contract suite
//! (`wyrd-metadata-conformance`) — the identical assertions redb passes — against
//! a real `TikvMetadataStore` (proposal 0007, M4.1 DoD: "TiKV passes the shared,
//! not forked, conformance suite for the basic operations").
//!
//! The run is **endpoint-gated**: with no `WYRD_TIKV_PD_ENDPOINTS` set (a laptop
//! or a PDCA worktree with no TiKV) it **skips cleanly** so `cargo xtask ci` stays
//! green; the `xtask tikv-conformance` job brings up the throwaway `deploy/` TiKV,
//! sets the endpoint, rebuilds with `--features tikv`, and runs it for real.

#![forbid(unsafe_code)]

/// The PD (Placement Driver) endpoints, or `None` when TiKV is not configured.
fn pd_endpoints() -> Option<Vec<String>> {
    match std::env::var("WYRD_TIKV_PD_ENDPOINTS") {
        Ok(raw) if !raw.trim().is_empty() => Some(
            raw.split(',')
                .map(|e| e.trim().to_string())
                .filter(|e| !e.is_empty())
                .collect(),
        ),
        _ => None,
    }
}

#[test]
fn trait_contract_against_tikv() {
    let Some(endpoints) = pd_endpoints() else {
        eprintln!(
            "wyrd-metadata-tikv: WYRD_TIKV_PD_ENDPOINTS not set — skipping the TiKV \
             conformance run (clean skip; the gate stays green without a TiKV)."
        );
        return;
    };
    run(endpoints);
}

#[cfg(feature = "tikv")]
fn run(endpoints: Vec<String>) {
    use wyrd_metadata_conformance as conformance;
    use wyrd_metadata_tikv::TikvMetadataStore;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    // The whole shared contract via the single `run_all` runner, so TiKV drives the
    // identical clause set redb does with no per-driver list to drift — the
    // read-consistency clauses (#419) now run here too. `make_store(tag)` hands each
    // clause a connection scoped to a fresh, isolated per-`tag` keyspace against the one
    // shared cluster (the pid keeps concurrent CI runs from colliding).
    runtime.block_on(conformance::run_all(|tag| {
        let endpoints = endpoints.clone();
        let namespace = format!("wyrd-conformance/{}/{tag}/", std::process::id()).into_bytes();
        async move {
            TikvMetadataStore::connect(endpoints)
                .await
                .expect("connect to TiKV")
                .with_namespace(namespace)
        }
    }));

    // The cap-scoped half of the same shared contract (#634): `scan_page` must
    // enumerate a population `scan` refuses whole, and must refuse a page bound of
    // zero. The suite cannot lower a cap through the trait seam — `with_scan_cap` is
    // a per-backend inherent method — so the driver hands back a store lowered to
    // whatever cap the suite asks for.
    runtime.block_on(conformance::run_all_cap_scoped(|tag, cap| {
        let endpoints = endpoints.clone();
        let namespace = format!("wyrd-conformance/{}/{tag}/", std::process::id()).into_bytes();
        async move {
            TikvMetadataStore::connect(endpoints)
                .await
                .expect("connect to TiKV")
                .with_namespace(namespace)
                .with_scan_cap(cap)
        }
    }));
}

#[cfg(not(feature = "tikv"))]
fn run(endpoints: Vec<String>) {
    let _ = endpoints;
    eprintln!(
        "wyrd-metadata-tikv: WYRD_TIKV_PD_ENDPOINTS is set but the crate was built without \
         `--features tikv` — skipping. Run it via `cargo xtask tikv-conformance`."
    );
}

/// **The `B_ops` calibration (#1098)** against TiKV, off-Check: the shared
/// `calibrate_batch_budget` times an operation-full and a byte-full batch, each exactly inside
/// production's batch budget, and asserts each commits within its operations ×
/// `SLOWEST_OP_MILLIS`. Gated exactly as [`trait_contract_against_tikv`]: it skips cleanly with no
/// PD endpoints, and `cargo xtask tikv-conformance` runs it for real.
#[test]
fn batch_budget_calibration_against_tikv() {
    let Some(endpoints) = pd_endpoints() else {
        eprintln!(
            "wyrd-metadata-tikv: WYRD_TIKV_PD_ENDPOINTS not set — skipping the batch-budget \
             calibration (clean skip; the gate stays green without a TiKV)."
        );
        return;
    };
    calibrate(endpoints);
}

#[cfg(feature = "tikv")]
fn calibrate(endpoints: Vec<String>) {
    use wyrd_core::multipart::{MAX_BATCH_BYTES, MAX_BATCH_OPS, SLOWEST_OP_MILLIS};
    use wyrd_metadata_conformance::{calibrate_batch_budget, stress_batch_experiment, BatchBudget};
    use wyrd_metadata_tikv::TikvMetadataStore;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    // Production's own values, never copies of them.
    let budget = BatchBudget {
        max_ops: u64::from(MAX_BATCH_OPS),
        max_bytes: MAX_BATCH_BYTES,
        slowest_op_millis: SLOWEST_OP_MILLIS,
    };
    // Every run its own namespace, as the FDB leg's prefix is: the pid, this process's stamp,
    // then the calibration's per-run tag. The stamp keeps a repeat run on a cluster that was not
    // wiped off the keys an earlier run's `require_absent` guards left behind.
    let run_stamp = nanos();
    let store = |tag: String| {
        let endpoints = endpoints.clone();
        let namespace =
            format!("wyrd-calibration/{}/{run_stamp}/{tag}/", std::process::id()).into_bytes();
        async move {
            TikvMetadataStore::connect(endpoints)
                .await
                .expect("connect to TiKV")
                .with_namespace(namespace)
        }
    };
    runtime.block_on(calibrate_batch_budget(store, budget));
    runtime.block_on(stress_batch_experiment(store, budget));
}

/// Nanoseconds since the epoch — the per-process component of the calibration's namespace.
#[cfg(feature = "tikv")]
// wall-clock exempt (test crate): namespace uniqueness must hold across runs against a live,
// persistent external cluster, so real time is the tool, as in the FDB leg (#619).
#[allow(clippy::disallowed_methods)]
fn nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

#[cfg(not(feature = "tikv"))]
fn calibrate(endpoints: Vec<String>) {
    let _ = endpoints;
    eprintln!(
        "wyrd-metadata-tikv: WYRD_TIKV_PD_ENDPOINTS is set but the crate was built without \
         `--features tikv` — skipping. Run it via `cargo xtask tikv-conformance`."
    );
}
