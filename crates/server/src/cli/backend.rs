use super::*;

/// The metadata backend `server` composes behind the unchanged `MetadataStore`
/// seam, chosen by configuration (proposal 0015 §"Backend selection in `server`",
/// §"Suggested PR sequence" slice 4). This is the composition change M4 exists to
/// demonstrate: selecting a backend is "pass a different concrete", not a refactor
/// of any consumer (ADR-0008/0016).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataBackend {
    /// Embedded redb — the dev / single-binary default, carrying no production
    /// durability promise (ADR-0014). Always available.
    Redb,
    /// Distributed TiKV — the production backend (ADR-0008). Compiled only under
    /// the OFF-by-default `tikv` feature, which forwards to `metadata-tikv`'s own
    /// `tikv` feature, so the default build never pulls the `tikv-client` tree.
    #[cfg(feature = "tikv")]
    Tikv,
    /// Distributed FoundationDB — the production backend (ADR-0042, superseding
    /// ADR-0008). Compiled only under the OFF-by-default `fdb` feature, which
    /// forwards to `metadata-fdb`'s own `fdb` feature, so the default build never
    /// links `libfdb_c`.
    #[cfg(feature = "fdb")]
    Fdb,
}

impl MetadataBackend {
    /// Select the backend from a config value (the `--metadata-backend` flag or the
    /// `WYRD_METADATA_BACKEND` env var). Absent ⇒ the redb dev default (ADR-0014).
    /// `tikv` / `fdb` are only accepted when the binary was built with the matching
    /// `--features`.
    pub fn from_config(value: Option<&str>) -> Result<Self, BoxError> {
        match value {
            None | Some("redb") => Ok(Self::Redb),
            #[cfg(feature = "tikv")]
            Some("tikv") => Ok(Self::Tikv),
            #[cfg(not(feature = "tikv"))]
            Some("tikv") => Err(
                "metadata backend `tikv` requires building `wyrd` with `--features tikv`".into(),
            ),
            #[cfg(feature = "fdb")]
            Some("fdb") => Ok(Self::Fdb),
            #[cfg(not(feature = "fdb"))]
            Some("fdb") => {
                Err("metadata backend `fdb` requires building `wyrd` with `--features fdb`".into())
            }
            Some(other) => Err(format!(
                "unknown metadata backend `{other}` (expected `redb`, `tikv`, or `fdb`)"
            )
            .into()),
        }
    }

    /// The `--metadata-backend` value that selects this backend: [`Self::from_config`]'s inverse.
    pub(super) fn flag_value(self) -> &'static str {
        match self {
            Self::Redb => "redb",
            #[cfg(feature = "tikv")]
            Self::Tikv => "tikv",
            #[cfg(feature = "fdb")]
            Self::Fdb => "fdb",
        }
    }
}

pub(super) fn resolve_backend(parsed: &ParsedArgs) -> Result<MetadataBackend, BoxError> {
    let value = match parsed.flag("metadata-backend") {
        Some(flag) => Some(flag.to_string()),
        None => std::env::var("WYRD_METADATA_BACKEND").ok(),
    };
    MetadataBackend::from_config(value.as_deref())
}

/// Connect the production TiKV metadata store from its PD endpoints
/// (`WYRD_TIKV_PD_ENDPOINTS`, comma-separated). Compiled only under the `tikv`
/// feature — the tikv selection arm is `#[cfg]`-gated out of the default build.
#[cfg(feature = "tikv")]
pub(super) async fn open_tikv_meta() -> Result<wyrd_metadata_tikv::TikvMetadataStore, BoxError> {
    let raw = std::env::var("WYRD_TIKV_PD_ENDPOINTS").map_err(|_| {
        "tikv backend: set WYRD_TIKV_PD_ENDPOINTS to the PD endpoints (comma-separated)"
    })?;
    let endpoints = parse_endpoints(&raw)?;
    wyrd_metadata_tikv::TikvMetadataStore::connect(endpoints).await
}

/// Connect the production FoundationDB metadata store. Compiled only under the
/// `fdb` feature — the fdb selection arm is `#[cfg]`-gated out of the default
/// build.
///
/// Unlike [`open_tikv_meta`], there is no pre-check env lookup here: the driver's
/// own `connect()` owns cluster-file env resolution (`WYRD_FDB_CLUSTER_FILE`) and
/// deliberately falls back to `/etc/foundationdb/fdb.cluster` when it is unset
/// (`metadata-fdb/src/lib.rs:432-441`, unit-tested at `:494-498`) — a hard
/// pre-check here would contradict that contract and break a stock FDB install
/// that relies on the default cluster file. The hint below is only error *context*
/// on a failed connect, not a precondition.
///
/// `async`, **exactly like [`open_tikv_meta`]**, and for the same reason: `connect()`
/// awaits a bounded `get_client_status()` readiness probe (#441's version-skew guard,
/// `metadata-fdb/src/lib.rs:1250`), and that future needs a running reactor. Every caller
/// of this helper is already inside one — four inside `runtime.block_on(async { … })`,
/// three inside an `async fn` — so driving the probe on a runtime of its own would
/// panic with Tokio's "Cannot start a runtime from within a runtime". Await it on the
/// caller's runtime instead; the seam is the peer's, not a new one.
#[cfg(feature = "fdb")]
pub(super) async fn open_fdb_meta() -> Result<wyrd_metadata_fdb::FdbMetadataStore, BoxError> {
    wyrd_metadata_fdb::FdbMetadataStore::connect()
        .await
        .map_err(|e| {
            format!("fdb backend: set WYRD_FDB_CLUSTER_FILE to the cluster file path: {e}").into()
        })
}

/// The L5 `Coordination` backend `server` composes behind the unchanged
/// `Coordination` seam, chosen by configuration (ADR-0006, proposal 0015
/// §"Deployment prerequisite", #365). Selecting it is "pass a different concrete",
/// not a refactor of any consumer (ADR-0008/0016) — the mirror of
/// [`MetadataBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinationBackend {
    /// Process-local in-memory coordination — the dev / single-binary default; a
    /// D server in a separate process is not discoverable by a separate gateway.
    Mem,
    /// etcd-backed coordination (ADR-0006): cross-process discovery, single-leader
    /// election, and fencing across machines. Compiled only under the OFF-by-default
    /// `etcd` feature, which forwards to `coordination-etcd`'s own `etcd` feature,
    /// so the default build never pulls the `etcd-client` tree.
    #[cfg(feature = "etcd")]
    Etcd,
}

impl CoordinationBackend {
    /// Select the backend from a config value (the `--coordination-backend` flag or
    /// the `WYRD_COORDINATION_BACKEND` env var). Absent ⇒ the in-memory dev default.
    /// `etcd` is only accepted when the binary was built `--features etcd`.
    pub fn from_config(value: Option<&str>) -> Result<Self, BoxError> {
        match value {
            None | Some("mem") => Ok(Self::Mem),
            #[cfg(feature = "etcd")]
            Some("etcd") => Ok(Self::Etcd),
            #[cfg(not(feature = "etcd"))]
            Some("etcd") => Err(
                "coordination backend `etcd` requires building `wyrd` with `--features etcd`"
                    .into(),
            ),
            Some(other) => Err(format!(
                "unknown coordination backend `{other}` (expected `mem` or `etcd`)"
            )
            .into()),
        }
    }
}

/// Resolve the coordination backend from config: the `--coordination-backend` flag
/// wins, else the `WYRD_COORDINATION_BACKEND` env var, else the in-memory default.
pub(super) fn resolve_coordination_backend(
    parsed: &ParsedArgs,
) -> Result<CoordinationBackend, BoxError> {
    let value = match parsed.flag("coordination-backend") {
        Some(flag) => Some(flag.to_string()),
        None => std::env::var("WYRD_COORDINATION_BACKEND").ok(),
    };
    CoordinationBackend::from_config(value.as_deref())
}

/// Connect the production etcd Coordination from its endpoints
/// (`WYRD_ETCD_ENDPOINTS`, comma-separated). Compiled only under the `etcd`
/// feature — the etcd selection arm is `#[cfg]`-gated out of the default build.
#[cfg(feature = "etcd")]
pub(super) async fn open_etcd_coordination(
) -> Result<wyrd_coordination_etcd::EtcdCoordination, BoxError> {
    let raw = std::env::var("WYRD_ETCD_ENDPOINTS").map_err(|_| {
        "etcd backend: set WYRD_ETCD_ENDPOINTS to the etcd endpoints (comma-separated)"
    })?;
    let endpoints = parse_endpoints(&raw)?;
    wyrd_coordination_etcd::EtcdCoordination::connect(&endpoints).await
}
