use super::*;
use wyrd_custodian::restore::MalformedReference;
use wyrd_traits::WriteBatch;

/// The probe's default bind follows `--bind`'s interface at the stable probe port:
/// a wildcard data bind must yield a wildcard probe (a container-loopback probe is
/// unreachable by every supervisor that dials the pod IP — Codex P1 on #587), and a
/// loopback data bind must keep a loopback probe (the derivation never exposes an
/// interface the operator did not already choose).
#[test]
fn the_default_health_bind_follows_the_data_bind_interface() {
    let wildcard = default_health_bind("0.0.0.0:50051".parse().unwrap());
    assert_eq!(wildcard, "0.0.0.0:50052".parse().unwrap());
    let loopback = default_health_bind("127.0.0.1:50051".parse().unwrap());
    assert_eq!(loopback, "127.0.0.1:50052".parse().unwrap());
    // The interface follows --bind; the PORT is the stable documented probe port —
    // independent of the data port, so a nonstandard data port cannot collide.
    let odd_port = default_health_bind("10.0.1.7:9000".parse().unwrap());
    assert_eq!(odd_port, "10.0.1.7:50052".parse().unwrap());
    // IPv6 data binds derive IPv6 probe binds.
    let v6 = default_health_bind("[::]:50051".parse().unwrap());
    assert_eq!(v6, "[::]:50052".parse().unwrap());
    // A scoped link-local bind KEEPS its scope: the scope names the interface, and
    // a derived `[fe80::1]:50052` without it commonly cannot bind at all.
    let scoped = default_health_bind("[fe80::1%2]:50051".parse().unwrap());
    assert_eq!(scoped, "[fe80::1%2]:50052".parse().unwrap());
    match scoped {
        std::net::SocketAddr::V6(v6) => assert_eq!(v6.scope_id(), 2),
        std::net::SocketAddr::V4(_) => unreachable!("a v6 bind derives a v6 probe"),
    }
}

/// The probe may never silently share the data listener's socket: a data bind ON
/// the stable probe port derives an identical address (Codex P2 on #587), and an
/// explicit `--health-bind` equal to `--bind` is the same mistake spelled out —
/// both must refuse at parse with the fix named, not surface later as a bare
/// `EADDRINUSE` from the second bind.
#[test]
fn a_probe_data_address_collision_refuses_at_parse() {
    // Derived collision: data plane parked on the stable probe port.
    let err = resolve_health_bind(None, "10.0.1.7:50052".parse().unwrap())
        .expect_err("a derived collision must refuse");
    assert!(err.contains("--health-bind") && err.contains("collides with --bind"));
    // Explicit collision.
    resolve_health_bind(Some("10.0.1.7:50051"), "10.0.1.7:50051".parse().unwrap())
        .expect_err("an explicit collision must refuse");
    // The healthy paths still resolve: derived...
    assert_eq!(
        resolve_health_bind(None, "0.0.0.0:50051".parse().unwrap()).unwrap(),
        "0.0.0.0:50052".parse().unwrap()
    );
    // ...and explicit.
    assert_eq!(
        resolve_health_bind(Some("10.0.1.7:9000"), "10.0.1.7:50051".parse().unwrap()).unwrap(),
        "10.0.1.7:9000".parse().unwrap()
    );
}

/// The collision guard must see through wildcards: a wildcard listener occupies its
/// port on EVERY interface, so `--bind 0.0.0.0:50051 --health-bind 127.0.0.1:50051`
/// fails at the second bind despite unequal addresses (Codex P2 on #587) — in either
/// direction. Distinct concrete IPs on one port coexist and must stay accepted.
#[test]
fn wildcard_probe_data_overlaps_refuse_and_distinct_ips_coexist() {
    // Wildcard data listener vs loopback probe, same port: refused.
    resolve_health_bind(Some("127.0.0.1:50051"), "0.0.0.0:50051".parse().unwrap())
        .expect_err("a wildcard data bind occupies the probe's port on every interface");
    // The mirror image: wildcard probe vs concrete data bind, same port.
    resolve_health_bind(Some("0.0.0.0:50051"), "10.0.1.7:50051".parse().unwrap())
        .expect_err("a wildcard probe bind would collide with the data listener");
    // Distinct concrete IPs on one port genuinely coexist: accepted.
    assert_eq!(
        resolve_health_bind(Some("10.0.1.8:50051"), "10.0.1.7:50051".parse().unwrap()).unwrap(),
        "10.0.1.8:50051".parse().unwrap()
    );
    // Families are distinguished: an IPv4 wildcard never covers an IPv6 listener,
    // so 0.0.0.0 + [::1] on one port coexist...
    assert_eq!(
        resolve_health_bind(Some("[::1]:50051"), "0.0.0.0:50051".parse().unwrap()).unwrap(),
        "[::1]:50051".parse().unwrap()
    );
    // ...and the [::]-vs-IPv4 pair is NOT refused at parse — whether it collides
    // depends on the host's IPV6_V6ONLY posture, so the CLI warns and lets the
    // actual bind adjudicate. The risk predicate itself is pinned separately.
    assert!(
        resolve_health_bind(Some("127.0.0.1:50051"), "[::]:50051".parse().unwrap()).is_ok(),
        "a platform-dependent overlap must not hard-refuse at parse"
    );
}

/// The dual-stack risk predicate: fires only for an IPv6 wildcard sharing a port
/// across families (either direction) — the one pair whose collision depends on
/// the host's `IPV6_V6ONLY` posture and therefore WARNS instead of refusing.
#[test]
fn dual_stack_overlap_risk_fires_only_for_the_v6_wildcard_cross_family() {
    let risk = |a: &str, b: &str| dual_stack_overlap_risk(a.parse().unwrap(), b.parse().unwrap());
    assert!(risk("[::]:50051", "127.0.0.1:50051"));
    assert!(risk("10.0.1.7:50051", "[::]:50051"));
    // A concrete v6 address, a v4 wildcard, or distinct ports: no dual-stack risk.
    assert!(!risk("[::1]:50051", "0.0.0.0:50051"));
    assert!(!risk("0.0.0.0:50051", "[::1]:50051"));
    assert!(!risk("[::]:50052", "127.0.0.1:50051"));
    // Same-family pairs are binds_collide's business, not this predicate's.
    assert!(!risk("0.0.0.0:50051", "127.0.0.1:50051"));
}

/// Scoped link-local IPv6 addresses collide only when the SCOPE matches too:
/// `[fe80::1%2]` and `[fe80::1%3]` are one `Ipv6Addr` on two different interfaces
/// and coexist — comparing `.ip()` alone would declare a false certain collision.
#[test]
fn scoped_ipv6_binds_collide_only_within_one_scope() {
    let collide = |a: &str, b: &str| binds_collide(a.parse().unwrap(), b.parse().unwrap());
    assert!(!collide("[fe80::1%2]:50051", "[fe80::1%3]:50051"));
    assert!(collide("[fe80::1%2]:50051", "[fe80::1%2]:50051"));
}

/// A `:0` probe port binds an OS-assigned ephemeral port that nothing exposes — the
/// startup log and `health_bind()` keep reporting `:0` while the real listener sits
/// where no supervisor can discover it (Codex P2 on #587). Refused at parse.
#[test]
fn an_ephemeral_probe_port_refuses_at_parse() {
    let err = resolve_health_bind(Some("127.0.0.1:0"), "127.0.0.1:50051".parse().unwrap())
        .expect_err("port 0 must refuse — an undiscoverable probe defeats its purpose");
    assert!(err.contains("concrete port"));
}

/// The reaper one-shot (#625) is refused with each flag it would have to ignore, named in
/// the refusal, and with none of them it is not refused. The flags that only tune the loop
/// are not among them.
#[test]
fn the_reaper_one_shot_refuses_each_flag_it_would_ignore() {
    let parse = |args: &[&str]| {
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        ParsedArgs::parse(&args).expect("the arguments parse")
    };
    for (flag, args) in [
        ("--gc-expired-pending", &["--gc-expired-pending"][..]),
        ("--endpoints", &["--endpoints", "http://127.0.0.1:9"]),
        ("--ids", &["--ids", "1"]),
        ("--failure-domains", &["--failure-domains", "rack-a"]),
    ] {
        let refusal =
            reaper_one_shot_conflict(&parse(args)).unwrap_or_else(|| panic!("{flag} is refused"));
        assert!(
            refusal.contains(&format!(
                "--reap-abandoned-uploads cannot be combined with {flag}:"
            )),
            "{refusal}"
        );
        assert!(
            refusal.contains(&format!("{flag} would be silently ignored")),
            "{refusal}"
        );
    }
    for accepted in [
        &["--reap-abandoned-uploads"][..],
        &["--data-dir", "d", "--zone", "z", "--reap-abandoned-uploads"],
        &["--interval-secs", "5", "--connect-timeout-secs", "5"],
    ] {
        assert_eq!(reaper_one_shot_conflict(&parse(accepted)), None);
    }
}

/// The reaper one-shot opens a redb store only where one already is. A data dir with no
/// `meta.redb`, and one whose `meta.redb` is a zero-length file, are each refused by path with
/// what was found there, and left as they were; an existing store is opened and named for
/// the outcome line by that same path.
#[test]
fn the_reaper_one_shot_opens_only_a_store_that_exists() {
    let dir = tempfile::tempdir().expect("temp dir");
    let data_dir = dir.path().to_str().expect("a utf-8 temp path");
    let path = dir.path().join("meta.redb");
    let refusal = |found: &str| {
        let refused = open_existing_local_meta_redb(data_dir)
            .err()
            .expect("no store yet")
            .to_string();
        assert!(
            refused.contains(&format!(
                "no metadata store at {}: {found}.",
                path.display()
            )),
            "{refused}"
        );
        assert!(refused.contains("creates none"), "{refused}");
        assert!(refused.contains("Check --data-dir"), "{refused}");
    };

    refusal("no file is there");
    assert!(!path.exists(), "the refusal created nothing");

    // The file a creating open would take for a new store: refused the same way, and still
    // empty afterwards — no database was initialized in it.
    std::fs::File::create(&path).expect("a zero-length file");
    refusal("the file is empty");
    assert_eq!(std::fs::metadata(&path).expect("still there").len(), 0);
    std::fs::remove_file(&path).expect("the empty file is removed");

    drop(open_local_meta_redb(data_dir).expect("a writer creates the store"));
    assert!(path.exists());
    let held = open_existing_local_meta_redb(data_dir).expect("the store is there now");
    assert_eq!(
        reaper_store_name(MetadataBackend::Redb, data_dir),
        format!("redb at {}", path.display())
    );

    // A store that is there and cannot be opened is not said to be missing: the store's own
    // error comes back as it is.
    let locked = open_existing_local_meta_redb(data_dir)
        .err()
        .expect("the first handle holds the lock")
        .to_string();
    assert!(!locked.contains("no metadata store at"), "{locked}");
    drop(held);
}

/// The outcome line of the reaper one-shot names WHICH networked store it ran on, not only
/// its backend: two configurations give two names, and two spellings of one give one. The
/// arms of [`reaper_store_name`] that call these are compiled only with their backends.
#[test]
fn the_reaper_one_shot_names_which_networked_store_it_ran_on() {
    let here = tikv_store_name(Some("http://pd-a:2379,http://pd-b:2379"));
    let there = tikv_store_name(Some("http://pd-z:2379"));
    assert_eq!(here, "tikv at PD http://pd-a:2379,http://pd-b:2379");
    assert_eq!(there, "tikv at PD http://pd-z:2379");
    assert_ne!(here, there, "two clusters, two names");
    // The name is the list the open connects with, so spacing does not make a second store.
    assert_eq!(
        tikv_store_name(Some(" http://pd-a:2379 , http://pd-b:2379,")),
        here
    );
    // No endpoint to name is said, never printed as a cluster.
    for nothing in [None, Some(""), Some(" , ")] {
        assert_eq!(
            tikv_store_name(nothing),
            "tikv, with WYRD_TIKV_PD_ENDPOINTS naming no PD endpoint"
        );
    }

    let packaged = fdb_store_name("/etc/foundationdb/fdb.cluster");
    let staging = fdb_store_name("/srv/staging/fdb.cluster");
    assert_eq!(
        packaged,
        "fdb at cluster file /etc/foundationdb/fdb.cluster"
    );
    assert_eq!(staging, "fdb at cluster file /srv/staging/fdb.cluster");
    assert_ne!(packaged, staging, "two cluster files, two names");
}

/// The `tikv` arm itself: the name is built from the variable the open reads. Whatever this
/// process's environment holds, the arm says exactly that — worked out here from the
/// variable's literal name, not through the constant the arm uses.
#[cfg(feature = "tikv")]
#[test]
fn the_tikv_arm_names_the_pd_endpoints_this_process_would_connect_to() {
    let expected = match std::env::var("WYRD_TIKV_PD_ENDPOINTS") {
        Ok(raw) if raw.split(',').any(|endpoint| !endpoint.trim().is_empty()) => format!(
            "tikv at PD {}",
            raw.split(',')
                .map(str::trim)
                .filter(|endpoint| !endpoint.is_empty())
                .collect::<Vec<_>>()
                .join(",")
        ),
        _ => "tikv, with WYRD_TIKV_PD_ENDPOINTS naming no PD endpoint".to_owned(),
    };
    assert_eq!(reaper_store_name(MetadataBackend::Tikv, "unused"), expected);
}

/// The `fdb` arm itself: the cluster file `connect()` would use — the variable's value, or
/// the package default when it is unset or blank — worked out here from the literal names.
#[cfg(feature = "fdb")]
#[test]
fn the_fdb_arm_names_the_cluster_file_this_process_would_connect_with() {
    let cluster_file = match std::env::var("WYRD_FDB_CLUSTER_FILE") {
        Ok(path) if !path.trim().is_empty() => path.trim().to_owned(),
        _ => "/etc/foundationdb/fdb.cluster".to_owned(),
    };
    assert_eq!(
        reaper_store_name(MetadataBackend::Fdb, "unused"),
        format!("fdb at cluster file {cluster_file}")
    );
}

/// The #551 one-shot is a VALUELESS flag — and adding it must not weaken the guard that a
/// dangling VALUE flag still fails (#531). Both halves, because the tempting shortcut
/// ("a flag whose next token is missing or starts with `--` is a boolean") would silently
/// turn `wyrd demo --log-level` into `log-level=true` and reopen exactly that hole.
#[test]
fn the_restore_one_shot_is_valueless_but_value_flags_still_demand_a_value() {
    let args: Vec<String> = ["--zone", "z", "--reconcile-after-restore"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let parsed = ParsedArgs::parse(&args).expect("a valueless flag must parse without a value");
    assert!(
        parsed.flag("reconcile-after-restore").is_some(),
        "--reconcile-after-restore must be recognised with no value"
    );
    // The #557 gate's arming flag is valueless too — and absent means absent, which is what
    // `cmd_custodian` maps to `ExpiredPendingPolicy::Defer`.
    assert!(
        parsed.flag("gc-expired-pending").is_none(),
        "--gc-expired-pending must not be conjured from arguments that never passed it"
    );
    let armed: Vec<String> = ["--gc-expired-pending"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let armed = ParsedArgs::parse(&armed).expect("--gc-expired-pending parses without a value");
    assert!(
        armed.flag("gc-expired-pending").is_some(),
        "--gc-expired-pending must be recognised with no value"
    );
    assert_eq!(
        parsed.flag("zone"),
        Some("z"),
        "value flags still take values"
    );

    // ...and the flag ORDER must not matter: valueless flag first, value flag after.
    let args: Vec<String> = ["--reconcile-after-restore", "--zone", "z"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let parsed = ParsedArgs::parse(&args).expect("valueless flag must not swallow the next flag");
    assert!(parsed.flag("reconcile-after-restore").is_some());
    assert_eq!(
        parsed.flag("zone"),
        Some("z"),
        "the valueless flag must not consume `--zone` as its value"
    );

    // The #531 guard, unchanged: a VALUE flag with no value is still an error.
    let dangling: Vec<String> = vec!["--log-level".to_string()];
    assert!(
        ParsedArgs::parse(&dangling).is_err(),
        "a dangling value flag must still FAIL — inferring `true` here is the hole #531 closed"
    );
}

/// **A dangling log flag fails at startup, on EVERY subcommand — `demo` included**
/// (#531 review).
///
/// `install_logging` used to swallow a `ParsedArgs` failure and fall back to the defaults,
/// on the reasoning that "the subcommand will report it properly". True for every role that
/// re-parses its tail — and FALSE for `demo`, which the dispatcher calls as `cmd_demo()`
/// with no args at all. So `wyrd demo --log-level` (value missing) installed the default
/// config and exited 0: the typo vanished, in the very PR whose point is that a malformed
/// log option stops the process.
///
/// Mutation guard: restore the `Err(_) => LogConfig::default()` arm and the `demo` case
/// below goes green while the others stay green — which is exactly how the hole survived.
#[test]
fn a_flag_without_a_value_fails_logging_setup_on_every_subcommand() {
    let argv = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    // `demo` is the one that mattered: it never re-parses its tail, so nothing downstream
    // would have caught this.
    assert!(
        install_logging(&argv(&["demo", "--log-level"])).is_err(),
        "`wyrd demo --log-level` (no value) must FAIL — `demo` never re-parses its tail, so \
         if logging setup swallows this the typo is silently ignored and the process exits 0",
    );
    // …and the roles that do re-parse still fail here, before any of them runs.
    assert!(install_logging(&argv(&["s3", "--log-format"])).is_err());
    assert!(install_logging(&argv(&["custodian", "--zone"])).is_err());

    // A well-formed invocation is unaffected — the check rejects malformed argv, not flags
    // it does not recognise (a subcommand's own unknown-flag handling is its business).
    assert!(install_logging(&argv(&["demo"])).is_ok());
    assert!(install_logging(&argv(&["s3", "--log-level", "warn"])).is_ok());
    assert!(install_logging(&argv(&[
        "custodian",
        "--zone",
        "z0",
        "--interval-secs",
        "15"
    ]))
    .is_ok(),);
}

/// `parse_durability` — `:95` `==`/`||` and `:110` `k == 0`. Pin every form:
/// the two `none` aliases, a real `rs(k,m)`, the `k == 0` refusal, and a
/// non-form. `!=`/`&&` on the alias test, or `!=` on the `k == 0` guard, each
/// flip one of these outcomes.
#[test]
fn parse_durability_maps_each_form() {
    assert_eq!(parse_durability("none").unwrap(), EcScheme::None);
    assert_eq!(parse_durability("replication(1)").unwrap(), EcScheme::None);
    assert_eq!(
        parse_durability("rs(2,1)").unwrap(),
        EcScheme::ReedSolomon { k: 2, m: 1 }
    );
    assert!(parse_durability("rs(0,1)").is_err(), "k must be at least 1");
    assert!(parse_durability("nonsense").is_err());
}

/// `require_aligned_topology` — the custodian rejects fabricated topology. With
/// `--endpoints` present, BOTH `--ids` and `--failure-domains` must be supplied
/// one-per-endpoint; a missing / short / long list is an error (never a positional
/// `id = index` / `domain = URL` fallback, which could collapse two real failure
/// domains into one and defeat cross-domain durability). Only exact alignment passes.
#[test]
fn require_aligned_topology_rejects_missing_or_mismatched_lists() {
    let d = |xs: &[&str]| xs.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    // Exact one-per-endpoint alignment is the ONLY accepted shape.
    assert!(require_aligned_topology(2, &[7, 9], &d(&["rack-a", "rack-b"])).is_ok());

    // Missing --ids entirely (the brief's canonical `wyrd custodian --otlp-endpoint …`
    // command, which omits topology): rejected, not fabricated positionally.
    assert!(require_aligned_topology(2, &[], &d(&["rack-a", "rack-b"])).is_err());
    // Missing --failure-domains entirely: rejected.
    assert!(require_aligned_topology(2, &[7, 9], &d(&[])).is_err());
    // Short / long lists (a typo dropping or adding an entry): rejected.
    assert!(require_aligned_topology(3, &[7, 9], &d(&["a", "b", "c"])).is_err());
    assert!(require_aligned_topology(2, &[7, 9, 11], &d(&["a", "b"])).is_err());
    assert!(require_aligned_topology(2, &[7, 9], &d(&["a", "b", "c"])).is_err());
}

/// `parse_endpoints` — `:413` `delete !`. The `!s.is_empty()` filter drops
/// blank entries and KEEPS the rest; deleting the `!` keeps only the blanks, so
/// every real endpoint list collapses to empty and errors.
#[test]
fn parse_endpoints_splits_trims_and_rejects_empty() {
    assert_eq!(
        parse_endpoints("http://a, http://b").unwrap(),
        vec!["http://a".to_string(), "http://b".to_string()]
    );
    assert_eq!(
        parse_endpoints("http://only").unwrap(),
        vec!["http://only".to_string()]
    );
    assert!(parse_endpoints("").is_err(), "no endpoints is an error");
    assert!(
        parse_endpoints("  ,  ").is_err(),
        "only-blank entries is an error"
    );
}

/// `ParsedArgs::parse` — `:585` `+= -> *=` on the flag branch's `i += 2`. A
/// `--flag value` consumes BOTH tokens; `*=` (or the positional branch's
/// `i *= 1`) leaves the value behind as a stray positional (or loops). Pin that
/// a flag's value is not a positional.
#[test]
fn parsed_args_consumes_flag_value_pairs() {
    let args: Vec<String> = ["a", "--k", "v", "b"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let parsed = ParsedArgs::parse(&args).unwrap();
    assert_eq!(
        parsed.positionals,
        vec!["a".to_string(), "b".to_string()],
        "a flag consumes its value; the value is not a positional"
    );
    assert_eq!(parsed.flag("k"), Some("v"));
}

/// `:46` `<<` — the default chunk size is 1 MiB; `>>` collapses it to 0.
#[test]
fn default_chunk_size_is_one_mib() {
    assert_eq!(DEFAULT_CHUNK_SIZE, 1 << 20);
}

/// `wyrd s3 --chunk-size` (#738): the accept/refuse decision, pinned in-process. The
/// binding test drives the built binary (`tests/s3_chunk_size_flag.rs`); this one makes
/// the same decision visible to coverage. Absent keeps the gateway default; the range is
/// `1 MiB..=16 MiB` inclusive; every refusal names the flag in the role's `s3:` style.
#[test]
fn s3_chunk_size_accepts_exactly_one_to_sixteen_mib() {
    assert_eq!(parse_s3_chunk_size(None).unwrap(), None);
    assert_eq!(parse_s3_chunk_size(Some("1048576")).unwrap(), Some(1 << 20));
    assert_eq!(
        parse_s3_chunk_size(Some("16777216")).unwrap(),
        Some(16 << 20)
    );
    for refused in [
        "0",
        "1",
        "524288",
        "1048575",
        "16777217",
        "1MiB",
        "",
        "-1",
        "18446744073709551616",
    ] {
        let err = parse_s3_chunk_size(Some(refused))
            .expect_err(refused)
            .to_string();
        assert!(
            err.starts_with("s3: ") && err.contains("--chunk-size"),
            "`{refused}` must be refused naming the flag, got: {err}"
        );
    }
}

/// The `--chunk-size` floor (#738 review): a single PUT publishes ONE flat chunk map
/// (one `ChunkRef` per chunk, one metadata value), so a chunk below the floor would accept
/// objects the default gateway stores but this one cannot publish — the metadata commit
/// failing only after every fragment is written. The floor is derived from the flat-map
/// capacity, lands on 1 MiB, and the refusal names it and the reason.
#[test]
fn s3_chunk_size_floor_keeps_the_default_single_put_envelope_representable() {
    use wyrd_core::multipart::MAX_MAP_CHUNKS;
    let map_chunks = MAX_MAP_CHUNKS as usize;
    let default_envelope = map_chunks * (1 << 20);
    assert_eq!(crate::MIN_CHUNK_SIZE, 1 << 20);
    // The floor holds the default envelope in a flat map; one byte less does not.
    assert!(crate::MIN_CHUNK_SIZE * map_chunks >= default_envelope);
    assert!((crate::MIN_CHUNK_SIZE - 1) * map_chunks < default_envelope);

    assert_eq!(
        parse_s3_chunk_size(Some("1048576")).unwrap(),
        Some(crate::MIN_CHUNK_SIZE)
    );
    for refused in ["1", "1048575"] {
        let err = parse_s3_chunk_size(Some(refused))
            .expect_err(refused)
            .to_string();
        assert!(
            err.starts_with("s3: --chunk-size ")
                && err.contains("too small")
                && err.contains("1048576")
                && err.contains(&format!("{MAX_MAP_CHUNKS} refs")),
            "`{refused}` must be refused naming the floor and why, got: {err}"
        );
    }
}

/// Every `serve_s3_dispatch` arm builds its gateway through `compose_s3_gateway`, so this
/// pins what each arm gets: `Some(n)` reaches the gateway, `None` leaves
/// `Gateway::new`'s 1 MiB default untouched.
#[test]
fn compose_s3_gateway_applies_the_chunk_size_only_when_given() {
    let dir = tempfile::tempdir().expect("temp dir");
    let compose = |chunk_size| {
        compose_s3_gateway(
            RedbMetadataStore::in_memory().expect("redb"),
            FsChunkStore::open(dir.path()).expect("fs store"),
            MemCoordination::new(),
            chunk_size,
        )
    };
    assert_eq!(compose(Some(2 << 20)).chunk_size, 2 << 20);
    assert_eq!(compose(Some(16 << 20)).chunk_size, 16 << 20);
    assert_eq!(compose(None).chunk_size, 1 << 20);
}

/// `serve_s3_role` is `pub`, so it re-checks the range itself: a caller that skips
/// `cmd_s3` still cannot start a role whose first large PUT would fail on the gRPC
/// transport. The refusal comes before anything is opened, so no local chunk store
/// appears. Bounded, because a role that wrongly starts serves forever.
#[tokio::test]
async fn serve_s3_role_refuses_an_out_of_range_chunk_size_before_opening_anything() {
    let dir = tempfile::tempdir().expect("temp dir");
    let data_dir = dir.path().to_str().expect("utf-8 path");
    for refused in [0, 1, (1 << 20) - 1, (16 << 20) + 1] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let served = tokio::time::timeout(
            Duration::from_secs(10),
            serve_s3_role(
                MetadataBackend::Redb,
                CoordinationBackend::Mem,
                data_dir,
                None,
                Some(refused),
                Vec::new(),
                "us-east-1".to_string(),
                listener,
                None,
            ),
        )
        .await
        .expect("an out-of-range chunk size must be refused, not served");
        let err = served.expect_err("refused").to_string();
        assert!(err.contains("--chunk-size"), "{refused}: {err}");
        assert!(
            !dir.path().join("chunks").exists(),
            "{refused}: the refusal must come before the chunk store is opened"
        );
    }
}

/// THE HOLLOW GREEN this command must never print (#651): the exit status and the text are
/// **one** decision, and each finding ALONE must both print its NEEDS-HUMAN paragraph and
/// flip the status. One finding at a time, because a chain of `||`s is green for the wrong
/// reason whenever a sibling finding is also set — and "the exit code ignores this one class"
/// is exactly what a restore script would file as a healthy run.
///
/// Pinned on the report alone: no backend, no fleet, no store.
#[test]
fn restore_needs_human_agrees_with_every_paragraph_it_prints() {
    let dangling = RestoreReport {
        dangling: vec![1],
        ..Default::default()
    };
    let misplaced = RestoreReport {
        misplaced: vec![2],
        ..Default::default()
    };
    // Two blockers, under the names the pass reports them by (`gc::object_name` escapes a
    // non-UTF-8 key rather than replacing its bytes), so "named" below means each of them and
    // not "one of them was mentioned".
    let unreadable = RestoreReport {
        unresolvable: vec!["inode:7".to_owned(), r"inode:\xff".to_owned()],
        ..Default::default()
    };
    // ...and the findings that are NOT a human's: this pass marking strays is it doing its
    // job, under-replication is the reconstruction loop's. Failing a restore script on either
    // would train an operator to ignore the status. It is also what stops the rule above
    // being satisfiable by failing every run.
    // A pending-ledger entry the pass could not read as a lease (PR #793 review): held, not
    // marked, and a human's — GC refuses the same value, so nothing else clears it.
    let pending = RestoreReport {
        pending_unreadable: vec!["pending:11".to_owned()],
        ..Default::default()
    };
    // A committed reference whose placement cannot be trusted (#690): read, so the reading is
    // still "complete", but not judged, and nothing repairs it.
    let malformed = RestoreReport {
        malformed_placements: vec![
            MalformedReference {
                object: Some("inode:9".to_owned()),
                chunk: 0xC0FFEE,
            },
            MalformedReference {
                object: None,
                chunk: 0xDECAF,
            },
        ],
        ..Default::default()
    };
    let routine = RestoreReport {
        stranded_marked: 4,
        under_replicated: vec![3],
        staged_skipped: 2,
        ..Default::default()
    };
    // An untrusted staged record (#839): named and not clean, but not a human's.
    let untrusted = RestoreReport {
        staged_untrusted: vec!["part:0123456789abcdef0123456789abcdef:000001".to_owned()],
        staged_skipped: 3,
        ..Default::default()
    };
    // A session the fence could not fence (#841): a human's — the restore has not declared it
    // dead. Sessions it DID fence are this pass doing its job: not a human's, and not clean.
    let unsettled = RestoreReport {
        sessions_unsettled: vec![UnsettledSession {
            session: "mpu:0123456789abcdef0123456789abcdef".to_owned(),
            cause: SessionUnsettled::EpochExhausted,
        }],
        ..Default::default()
    };
    let fenced = RestoreReport {
        sessions_fenced: 2,
        ..Default::default()
    };
    let segments = RestoreReport {
        sessions_fenced: 1,
        segments_unaccounted: vec![wyrd_custodian::restore::UnaccountedSegments {
            session: "mpu:abababababababababababababababab".to_owned(),
            record: "seg:0123456789abcdef0123456789abcdef:3:000001".to_owned(),
            fault: wyrd_custodian::restore::SegmentFault::KeyNotOfGroup,
        }],
        ..Default::default()
    };
    // The budget-profile preflight refused the pass (#806): `mpuctl` is named, and the text
    // must never tell the operator to remove it.
    let refused = RestoreReport {
        unresolvable: vec!["mpuctl".to_owned()],
        profile_refusal: Some("the stored mpuctl profile differs".to_owned()),
        ..Default::default()
    };
    assert!(
        !refused.sessions_settled(),
        "a refused pass settled no session"
    );
    let refusal = restore_verdict(&refused).lines.join("\n");
    assert!(
        refusal.contains("the stored mpuctl profile differs")
            && refusal.contains("Do NOT remove or rewrite `mpuctl`")
            && !refusal.contains("Repair or remove the record(s)"),
        "{refusal}"
    );
    for (report, human) in [
        (&dangling, true),
        (&misplaced, true),
        (&unreadable, true),
        (&refused, true),
        (&pending, true),
        (&malformed, true),
        (&unsettled, true),
        (&segments, true),
        (&routine, false),
        (&untrusted, false),
        (&fenced, false),
    ] {
        let verdict = restore_verdict(report);
        let printed = verdict.lines.join("\n");
        // The status is the REPORT's own predicate — a finding added to the report reaches
        // the exit code by definition, not by whoever edits this function remembering to
        // widen an `||` chain.
        assert_eq!(
            (verdict.needs_human, report.needs_human()),
            (human, human),
            "exit status disagrees with the finding: {report:?} / {printed}"
        );
        assert_eq!(
            printed.contains("NEEDS-HUMAN"),
            human,
            "a paragraph without the status behind it, or the reverse: {report:?} / {printed}"
        );
        // `is_clean` is the strict superset: nothing that needs a human is ever clean (nor is
        // a run holding a chunk over an untrusted staged record).
        assert!(!(human && report.is_clean()), "{report:?}");
        assert!(
            report.staged_untrusted.is_empty() || !report.is_clean(),
            "{report:?}"
        );
        // A fence is work this pass did, so a run that fenced a session is never clean.
        assert!(
            report.sessions_fenced == 0 || !report.is_clean(),
            "{report:?}"
        );
        // "complete" is a claim about a reading that FINISHED, and an operator greps this
        // line for exactly that word — so it appears iff nothing was unreadable, and the
        // blocking record is NAMED where they read it rather than left to a log.
        assert_eq!(
            printed.contains("post-restore reconciliation complete"),
            report.unresolvable.is_empty(),
            "{printed}"
        );
        // ...and the UNREADABLE paragraph's fleet-wide claim quotes the marked count
        // printed a line above rather than restating it, so the two can never contradict
        // each other (never assert a fact the report cannot carry).
        assert_eq!(
            printed.contains(&format!(
                "({} stranded fragment(s) marked, above)",
                report.stranded_marked
            )),
            !report.unresolvable.is_empty(),
            "{printed}"
        );
        // Every record the pass could not read is NAMED in what the operator is shown, not
        // merely counted. A count tells them a repair is needed and not which record to
        // repair, and the operator this command is written for is mid-restore at a terminal
        // — the log collector is one of the things a restore brings back up.
        for object in report
            .unresolvable
            .iter()
            .chain(&report.pending_unreadable)
            .chain(&report.staged_untrusted)
            .chain(report.sessions_unsettled.iter().map(|s| &s.session))
            .chain(report.segments_unaccounted.iter().map(|s| &s.session))
            .chain(report.segments_unaccounted.iter().map(|s| &s.record))
        {
            assert!(
                printed.contains(object.as_str()),
                "the record {object} is not named in what the operator reads: {printed}"
            );
        }
        // ...and a malformed placement by object AND chunk, in a paragraph of its own.
        for found in &report.malformed_placements {
            let object = found.object.as_deref().unwrap_or("object not established");
            let named = format!("{object} (chunk {})", wyrd_traits::chunk_hex(found.chunk));
            assert!(printed.contains(&named), "{named:?}: {printed}");
        }
        assert_eq!(
            printed.contains("action=malformed-placement"),
            !report.malformed_placements.is_empty(),
            "{printed}"
        );
        // ...and the NOT-fenced paragraph appears exactly when a session was left unfenced.
        assert_eq!(
            printed.contains("could NOT be fenced"),
            !report.sessions_unsettled.is_empty(),
            "{printed}"
        );
        // ...and the fenced-but-a-human's paragraph exactly when one was named.
        assert_eq!(
            printed.contains("action=session-segments-unaccounted"),
            !report.segments_unaccounted.is_empty(),
            "{printed}"
        );
    }
}

/// Issue #690: a malformed committed placement is counted on the summary line and named, object and
/// chunk, in a paragraph that speaks of the REFERENCE. The chunk here is also dangling through a
/// valid reference, so a paragraph that called its bytes safe, or lost, would contradict the
/// output or claim what the pass did not judge. Past the cap the rest are counted.
#[test]
fn restore_verdict_names_malformed_placements_without_judging_the_bytes() {
    let reference = |n: usize| MalformedReference {
        object: Some(format!("inode:{n}")),
        chunk: 0xC0FFEE,
    };
    let report = RestoreReport {
        dangling: vec![0xC0FFEE],
        malformed_placements: (0..=NAMED_UNREADABLE_RECORDS).map(reference).collect(),
        ..Default::default()
    };
    let verdict = restore_verdict(&report);
    let printed = verdict.lines.join("\n");
    assert!(verdict.needs_human, "{printed}");
    for needle in [
        "post-restore reconciliation complete",
        "21 committed placement(s) MALFORMED",
    ] {
        assert!(verdict.lines[0].contains(needle), "{needle:?}: {printed}");
    }
    assert!(printed.contains("1 chunk(s) are LOST"), "{printed}");
    let paragraph = verdict
        .lines
        .iter()
        .find(|line| line.contains("have a MALFORMED placement"))
        .unwrap_or_else(|| panic!("no malformed paragraph: {printed}"));
    for needle in [
        "NEEDS-HUMAN — 21 committed reference(s)",
        "inode:0 (chunk 00000000000000000000000000c0ffee)",
        "inode:19 (chunk",
        "and 1 more (the audit log names every one)",
        "gives no verdict on the chunk's bytes",
        "marked none of that chunk's fragments",
        "comes from another reference to it, and stands",
        "re-run this pass",
    ] {
        assert!(paragraph.contains(needle), "{needle:?}: {paragraph}");
    }
    assert!(!paragraph.contains("inode:20"), "{paragraph}");
    for never in ["lost", "safe", "intact"] {
        assert!(
            !paragraph.to_lowercase().contains(never),
            "{never:?}: {paragraph}"
        );
    }
}

/// Issue #841: the summary counts fenced and unfenced sessions, and a NEEDS-HUMAN paragraph
/// names each unfenced one by key, counted by cause (fenced alone: the agreement test).
#[test]
fn restore_verdict_counts_fenced_sessions_and_names_the_ones_it_could_not_fence() {
    let unsettled = |pair: &str, cause| UnsettledSession {
        session: format!("mpu:{}", pair.repeat(16)),
        cause,
    };
    let fault = "malformed".to_owned();
    let key = "retire:bytes:s:x:3".to_owned();
    let sessions = vec![
        unsettled("a1", SessionUnsettled::ChangedUnderPass),
        unsettled("a2", SessionUnsettled::ValueUndecodable { fault }),
        unsettled("a3", SessionUnsettled::ObligationKeyTaken { key }),
        unsettled("a4", SessionUnsettled::ChangedUnderPass),
    ];
    let report = RestoreReport {
        sessions_fenced: 3,
        sessions_unsettled: sessions.clone(),
        ..Default::default()
    };
    let verdict = restore_verdict(&report);
    let printed = verdict.lines.join("\n");
    assert!(verdict.needs_human, "{printed}");
    for needle in [
        "3 upload session(s) fenced",
        "4 upload session(s) NOT fenced",
    ] {
        assert!(verdict.lines[0].contains(needle), "{needle:?}: {printed}");
    }
    let paragraph = verdict
        .lines
        .iter()
        .find(|l| l.contains("could NOT be fenced"));
    let paragraph = paragraph.unwrap_or_else(|| panic!("no unfenced paragraph: {printed}"));
    for needle in sessions.iter().map(|s| s.session.as_str()).chain([
        "2 changed while this pass ran",
        "1 whose value will not decode",
        "1 whose retirement key was already taken",
        "action=session-unsettled",
    ]) {
        assert!(paragraph.contains(needle), "{needle:?}: {paragraph}");
    }
    assert!(
        !paragraph.contains("last epoch"),
        "only the causes that occur: {paragraph}"
    );
}

/// Issue #810: the operator reads whether the run completed its restore-fence generation, by
/// number — complete beside a finding that is not a session's (a dangling chunk), not
/// complete beside a session that needs a human — and the line moves no exit status: the
/// status stays the report's own predicate. A report no pass returned prints no such line.
#[test]
fn restore_verdict_says_whether_the_fence_generation_completed() {
    let first = FenceGeneration::next(None).expect("generation 1");
    let second = FenceGeneration::next(Some(&first)).expect("generation 2");
    let complete = RestoreReport {
        dangling: vec![1],
        sessions_fenced: 1,
        fence_generation: Some(second.completed()),
        ..Default::default()
    };
    let open = RestoreReport {
        sessions_unsettled: vec![UnsettledSession {
            session: "mpu:0123456789abcdef0123456789abcdef".to_owned(),
            cause: SessionUnsettled::ChangedUnderPass,
        }],
        fence_generation: Some(second),
        ..Default::default()
    };
    let clean = RestoreReport {
        fence_generation: Some(first.completed()),
        ..Default::default()
    };
    for (report, line, human) in [
        (&complete, "restore-fence generation 2 COMPLETE", true),
        (&open, "restore-fence generation 2 NOT complete", true),
        (&clean, "restore-fence generation 1 COMPLETE", false),
    ] {
        let verdict = restore_verdict(report);
        let printed = verdict.lines.join("\n");
        assert!(printed.contains(line), "{line:?}: {printed}");
        let other = if line.ends_with("COMPLETE") {
            "NOT complete"
        } else {
            "COMPLETE"
        };
        assert!(!printed.contains(other), "{other:?}: {printed}");
        assert_eq!((verdict.needs_human, report.needs_human()), (human, human));
    }
    let complete = restore_verdict(&complete).lines.join("\n");
    assert!(
        complete.contains("BEFORE re-enabling any gateway"),
        "{complete}"
    );
    let none = restore_verdict(&RestoreReport::default()).lines.join("\n");
    assert!(!none.contains("restore-fence generation"), "{none}");
}

/// Issue #810: what the operator reads about the restore-fence generation is what the pass
/// left in the store, not a report built by hand. Two runs of the one-shot's own backend
/// dispatch ([`run_restore_reconcile_over_backend`]) over one real redb store: the first,
/// over an `Open` session, leaves generation 1 complete; the second, over an `mpu:` key that
/// names no upload, leaves generation 2 NOT complete. Each time the report carries the record
/// the store holds, and the verdict prints that generation and not its opposite.
#[tokio::test]
async fn restore_verdict_prints_the_generation_the_pass_left_in_the_store() {
    use wyrd_core::multipart::{decode_fence_generation, decode_session_record, MPUFENCE_KEY};
    let dir = tempfile::tempdir().expect("temp dir");
    let data_dir = dir.path().to_str().expect("utf-8 path");
    let telemetry = DurabilityTelemetry::new(ExporterConfig::Prometheus).expect("telemetry");
    let service = CustodianService::new(telemetry);
    let session = "{\"parent\":42,\"object\":\"o\",\"created_at_millis\":100,\
                   \"clock_source\":\"wall\",\"segment_nonce\":\
                   \"0123456789abcdef0123456789abcdef\",\"epoch\":3,\"attempts\":1,\
                   \"state\":{\"kind\":\"Open\"}}"
        .as_bytes();
    decode_session_record(session).expect("a session the fence can fence");
    let runs = [
        (format!("mpu:{}", "a1".repeat(16)), (1, true), false),
        ("mpu:not-an-upload".to_owned(), (2, false), true),
    ];
    for (key, (generation, complete), human) in runs {
        let meta = open_local_meta_redb(data_dir).expect("redb");
        let seeded = WriteBatch::new().put(key.into_bytes(), session.to_vec());
        let outcome = meta.commit(seeded).await.expect("seeded");
        assert_eq!(outcome, CommitOutcome::Committed);
        drop(meta);

        let report = run_restore_reconcile_over_backend(
            MetadataBackend::Redb,
            data_dir,
            &service,
            &[],
            RESTORE_GRACE_WINDOW_MILLIS,
            10_000,
        )
        .await
        .expect("the pass runs");

        let meta = open_local_meta_redb(data_dir).expect("redb");
        let stored = meta.get(MPUFENCE_KEY).await.expect("read");
        let stored = decode_fence_generation(&stored.expect("the pass wrote its generation"));
        let stored = stored.expect("the record decodes");
        assert_eq!(
            (stored.generation(), stored.is_complete()),
            (generation, complete)
        );
        assert_eq!(report.fence_generation, Some(stored), "{report:?}");
        let verdict = restore_verdict(&report);
        let printed = verdict.lines.join("\n");
        let says = |complete: bool| {
            let state = if complete { "COMPLETE" } else { "NOT complete" };
            format!("restore-fence generation {generation} {state}")
        };
        assert!(printed.contains(&says(complete)), "{printed}");
        assert!(!printed.contains(&says(!complete)), "{printed}");
        assert_eq!(verdict.needs_human, human, "{printed}");
    }
}

/// The bound on naming unfenced sessions is [`named_records`]' own: of 21, the first 20 are
/// named and the last counted, while the total is the report's.
#[test]
fn restore_verdict_names_unfenced_sessions_and_counts_the_ones_it_cannot_fit() {
    let sessions: Vec<UnsettledSession> = (0..=NAMED_UNREADABLE_RECORDS)
        .map(|n| UnsettledSession {
            session: format!("mpu:{n:032x}"),
            cause: SessionUnsettled::ChangedUnderPass,
        })
        .collect();
    let report = RestoreReport {
        sessions_unsettled: sessions.clone(),
        ..Default::default()
    };
    let printed = restore_verdict(&report).lines.join("\n");
    let (named, last) = sessions.split_at(NAMED_UNREADABLE_RECORDS);
    for session in named {
        assert!(
            printed.contains(&session.session),
            "{}: {printed}",
            session.session
        );
    }
    assert!(
        !printed.contains(&last[0].session),
        "the bound must bind: {printed}"
    );
    for needle in [
        "and 1 more (the audit log names every one)",
        "21 upload session(s) the restored image holds could NOT be fenced",
        "21 changed while this pass ran",
    ] {
        assert!(printed.contains(needle), "{needle:?}: {printed}");
    }
}

/// Issue #839: the summary counts staged skips, and an untrusted staged record is named on an
/// INFORMATIONAL line — the status stays `needs_human()`. The line claims only that the pass
/// marked none of those fragments: not that the staged bytes survived, and no cleanup (#659).
#[test]
fn restore_verdict_counts_staged_skips_and_names_untrusted_staged_records_as_information() {
    let upload = "0123456789abcdef0123456789abcdef";
    let records = vec![
        format!("part:{upload}:000001"),
        format!("sidx:{upload}:000002:9"),
    ];
    let report = RestoreReport {
        staged_skipped: 5,
        staged_untrusted: records.clone(),
        ..Default::default()
    };
    let verdict = restore_verdict(&report);
    let printed = verdict.lines.join("\n");

    assert!(!verdict.needs_human, "{printed}");
    assert!(!report.is_clean(), "{report:?}");
    // Counted on the summary line, whose reading still FINISHED ("complete").
    for needle in [
        "post-restore reconciliation complete",
        "5 kept for multipart uploads' staged records",
        "2 staged multipart record(s) untrusted",
    ] {
        assert!(verdict.lines[0].contains(needle), "{needle:?}: {printed}");
    }
    let note = verdict
        .lines
        .iter()
        .find(|line| line.contains("could not be TRUSTED"))
        .unwrap_or_else(|| panic!("no line names the untrusted records: {printed}"));
    for needle in records.iter().map(String::as_str).chain([
        "marked none of their fragments",
        "did not check that their staged bytes survived the restore",
        "not a clean bill",
        "does not change the exit status",
        "action=untrusted-staged-record",
    ]) {
        assert!(note.contains(needle), "{needle:?}: {note}");
    }
    for never in [
        "NEEDS-HUMAN",
        "automatic",
        "clean up",
        "cleanup",
        "will be removed",
    ] {
        assert!(
            !note.to_lowercase().contains(&never.to_lowercase()),
            "{never:?}: {note}"
        );
    }
    // Kept fragments alone are protection, not a finding: no such line, and clean.
    let kept_only = RestoreReport {
        staged_skipped: 5,
        ..Default::default()
    };
    let printed = restore_verdict(&kept_only).lines.join("\n");
    assert!(!printed.contains("could not be TRUSTED"), "{printed}");
    assert!(kept_only.is_clean(), "{kept_only:?}");
}

/// The bound on that naming, from both sides: up to [`NAMED_UNREADABLE_RECORDS`] blockers are
/// named inline, and any beyond it are **counted** rather than dropped — so the line stays one
/// an operator can read when a whole namespace is damaged, and never claims to have named
/// records it did not. The audit trail and [`RestoreReport::unresolvable`] carry the full list
/// either way.
#[test]
fn restore_verdict_names_the_blocking_records_and_counts_the_ones_it_cannot_fit() {
    let over = 3;
    let names: Vec<String> = (0..NAMED_UNREADABLE_RECORDS + over)
        .map(|id| format!("inode:{id}"))
        .collect();
    let report = RestoreReport {
        unresolvable: names.clone(),
        ..Default::default()
    };
    let printed = restore_verdict(&report).lines.join("\n");

    for object in names.iter().take(NAMED_UNREADABLE_RECORDS) {
        assert!(
            printed.contains(object.as_str()),
            "{object} is within the bound and must be named: {printed}"
        );
    }
    assert!(
        !printed.contains(names.last().unwrap().as_str()),
        "the bound must actually bind — otherwise a store whose whole namespace is damaged \
         prints every key into one line: {printed}"
    );
    assert!(
        printed.contains(&format!("and {over} more")),
        "records past the bound must be COUNTED, never silently dropped: {printed}"
    );
    assert!(
        printed.contains(&format!("{} record(s) could not be READ", names.len())),
        "...and the total is the report's own, not the number that fitted: {printed}"
    );
}

/// Issue #803: the post-restore pass reports a staged multipart record it could not read in
/// the same field as a committed object (`RestoreReport::unresolvable`, keys as the pass names
/// them — `custodian::gc::object_name`), so what the operator reads names both kinds as what
/// they are. Calling a `part:` or `sidx:` key a "committed object" sends a repair after a file
/// that was never published, and the audit action to look for is the staged one.
///
/// The mixed report and a report holding one staged part record alone each need a human, say
/// INCOMPLETE, count and name every record as a record, and point at both audit actions —
/// never at "committed object(s)".
#[test]
fn restore_verdict_names_unreadable_staged_records_as_staged() {
    let upload = "0123456789abcdef0123456789abcdef";
    let part = format!("part:{upload}:000001");
    let mixed = RestoreReport {
        unresolvable: vec![
            "inode:7".to_owned(),
            format!("mpu:{upload}"),
            part.clone(),
            format!("sidx:{upload}:000001:9"),
        ],
        ..Default::default()
    };
    let part_only = RestoreReport {
        unresolvable: vec![part],
        ..Default::default()
    };
    for report in [&mixed, &part_only] {
        let verdict = restore_verdict(report);
        let printed = verdict.lines.join("\n");
        let count = report.unresolvable.len();
        assert!(verdict.needs_human, "{printed}");
        for needle in [
            "INCOMPLETE".to_owned(),
            format!("{count} record(s) UNREADABLE"),
            format!("{count} record(s) could not be READ"),
            "staged multipart record".to_owned(),
            "action=unresolvable-chunk-map".to_owned(),
            "action=unresolvable-staged-record".to_owned(),
        ]
        .iter()
        .chain(&report.unresolvable)
        {
            assert!(
                printed.contains(needle.as_str()),
                "the verdict does not say {needle:?}: {printed}"
            );
        }
        for stale in [
            "committed object(s) UNREADABLE",
            "committed object(s) could not be READ",
        ] {
            assert!(
                !printed.contains(stale),
                "the verdict still calls every unreadable record a committed object \
                 ({stale:?}): {printed}"
            );
        }
    }
}

/// The commands `wyrd mpu abort` prints name the store it acted on, so they run over it from
/// any shell: the backend by name and, for redb, the absolute directory as one shell word,
/// whatever quotes or spaces it holds; for a networked backend, each variable its open read,
/// as an assignment scoped to the command. The networked spellings are built here by hand, as
/// [`store_spelling`]'s `tikv` and `fdb` arms build them; those arms are compiled only with
/// their backends, and tested there below.
#[test]
fn the_printed_commands_name_the_store_the_abort_acted_on() {
    let redb = store_spelling(MetadataBackend::Redb, "/srv/it's a dir").unwrap();
    assert_eq!(
        redb.command("custodian --reap-abandoned-uploads"),
        r"wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/srv/it'\''s a dir'"
    );
    let tikv = StoreSpelling {
        backend: "tikv",
        data_dir: None,
        environment: vec![(
            TIKV_PD_ENDPOINTS_ENV,
            "http://pd-a:2379,http://pd-b:2379".to_owned(),
        )],
    };
    assert_eq!(
        tikv.command("custodian --reap-abandoned-uploads"),
        "WYRD_TIKV_PD_ENDPOINTS='http://pd-a:2379,http://pd-b:2379' wyrd custodian \
         --reap-abandoned-uploads --metadata-backend tikv"
    );
    let fdb = StoreSpelling {
        backend: "fdb",
        data_dir: None,
        environment: vec![
            ("WYRD_FDB_CLUSTER_FILE", "/clusters/a's.cluster".to_owned()),
            (
                "WYRD_FDB_EXTERNAL_CLIENT_DIR",
                "/opt/fdb clients".to_owned(),
            ),
        ],
    };
    assert_eq!(
        fdb.command("mpu abort --upload-id X"),
        r"WYRD_FDB_CLUSTER_FILE='/clusters/a'\''s.cluster' WYRD_FDB_EXTERNAL_CLIENT_DIR='/opt/fdb clients' wyrd mpu abort --upload-id X --metadata-backend fdb"
    );
    assert_eq!(shell_quoted("wyrd-data"), "'wyrd-data'");
    assert_eq!(shell_quoted("''"), r"''\'''\'''");
}

/// The redb directory is resolved against the working directory the abort ran in, once, so
/// the store it opens, names and prints is one absolute path; an absolute one is kept.
#[test]
fn the_abort_resolves_its_redb_directory_to_an_absolute_path() {
    let here = std::env::current_dir().expect("a working directory");
    let resolved = absolute_path("--data-dir", "it's a store").expect("resolved");
    assert!(Path::new(&resolved).is_absolute(), "{resolved}");
    assert_eq!(Path::new(&resolved), here.join("it's a store"));
    assert_eq!(
        absolute_path("--data-dir", "/srv/wyrd").unwrap(),
        "/srv/wyrd"
    );
}

/// The `tikv` arm itself: the address spelled is the PD endpoints this process would connect
/// to, as the open parses them, worked out here from the variable's literal name. Run with
/// the variable set for the one command (`WYRD_TIKV_PD_ENDPOINTS=' http://a:1 , http://b:2'
/// cargo test …`), it is that value that reaches the printed command.
#[cfg(feature = "tikv")]
#[test]
fn the_tikv_spelling_carries_the_pd_endpoints_this_process_connects_to() {
    let address = std::env::var("WYRD_TIKV_PD_ENDPOINTS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|endpoint| !endpoint.is_empty())
                .collect::<Vec<_>>()
                .join(",")
        })
        .filter(|joined| !joined.is_empty())
        .map(|joined| ("WYRD_TIKV_PD_ENDPOINTS", joined));
    assert_eq!(
        store_spelling(MetadataBackend::Tikv, "unused").unwrap(),
        StoreSpelling {
            backend: "tikv",
            data_dir: None,
            environment: address.into_iter().collect(),
        }
    );
}

/// The environment a printed command carries for a networked backend's paths: each path in
/// effect, made absolute against this process's working directory so it names the same path
/// from any directory, an absolute one kept, and a variable with none in effect left out.
#[test]
fn the_printed_environment_carries_each_path_in_effect_absolute() {
    let here = std::env::current_dir().expect("a working directory");
    assert_eq!(
        path_environment(vec![
            ("CLUSTER", Some("clusters/a.cluster".to_owned())),
            ("UNSET", None),
            ("CLIENTS", Some("/opt/fdb clients".to_owned())),
        ])
        .unwrap(),
        vec![
            (
                "CLUSTER",
                here.join("clusters/a.cluster")
                    .into_os_string()
                    .into_string()
                    .unwrap()
            ),
            ("CLIENTS", "/opt/fdb clients".to_owned()),
        ]
    );
}

/// The `fdb` arm itself: the cluster file `connect()` would use — the variable's value, or
/// the package default when it is unset or blank — and the external-client directory the
/// network boots with, only when one is in effect, each made absolute against this process's
/// working directory, worked out here from the literal names. Run with the variables set for
/// the one command (`WYRD_FDB_CLUSTER_FILE=a.cluster WYRD_FDB_EXTERNAL_CLIENT_DIR=clients
/// cargo test …`), it is those values that reach the printed command.
#[cfg(feature = "fdb")]
#[test]
fn the_fdb_spelling_carries_the_cluster_file_and_client_directory_it_connects_with() {
    let absolute = |path: &str| {
        std::env::current_dir()
            .expect("a working directory")
            .join(path)
            .into_os_string()
            .into_string()
            .expect("a UTF-8 path")
    };
    let in_effect = |variable| {
        std::env::var(variable)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let cluster_file = in_effect("WYRD_FDB_CLUSTER_FILE")
        .unwrap_or_else(|| "/etc/foundationdb/fdb.cluster".to_owned());
    let mut environment = vec![("WYRD_FDB_CLUSTER_FILE", absolute(&cluster_file))];
    if let Some(dir) = in_effect("WYRD_FDB_EXTERNAL_CLIENT_DIR") {
        environment.push(("WYRD_FDB_EXTERNAL_CLIENT_DIR", absolute(&dir)));
    }
    assert_eq!(
        store_spelling(MetadataBackend::Fdb, "unused").unwrap(),
        StoreSpelling {
            backend: "fdb",
            data_dir: None,
            environment,
        }
    );
}

/// Every answer of the operator abort, and its exit: 0 while the session is `Aborting`, with
/// the teardown one-shot and this upload's own stop condition named then, both spelled for the
/// store, and what to do instead when a pass holds this upload itself; a fence claimed only
/// for an acknowledged commit; "nothing written" never said after a fence commit whose
/// outcome is unknown.
#[test]
fn the_operator_abort_answers_claim_only_what_the_store_showed() {
    let upload = UploadId::new("ab".repeat(16)).unwrap();
    let spelling = store_spelling(MetadataBackend::Redb, "/x").unwrap();
    let answer = |outcome| operator_abort_answer(&upload, "redb at x", &spelling, &outcome);
    let teardown =
        "run `wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/x'`";
    let stop = format!(
        "until `wyrd mpu abort --upload-id {upload} --metadata-backend redb --data-dir '/x'` \
         answers that upload {upload} is absent"
    );
    let held_here = format!(
        "one whose held lines name upload {upload} (a partial-fleet hold, say) will not clear \
         by repeating that metadata-only one-shot: stop it, and run the custodian over the \
         same store without --reap-abandoned-uploads, with --endpoints, --ids and \
         --failure-domains for the whole fleet"
    );
    let next = |said: &str| {
        assert!(said.contains(teardown), "{said}");
        assert!(said.contains(&stop), "{said}");
        assert!(said.contains("BLOCKED"), "{said}");
        assert!(said.contains(&held_here), "{said}");
        assert!(!said.contains("until it reports satisfied"), "{said}");
    };

    let (succeeds, said) = answer(OperatorAbortOutcome::Fenced { epoch: 3 });
    assert!(succeeds && said.contains("fenced to Aborting@3"), "{said}");
    next(&said);

    let (succeeds, said) = answer(OperatorAbortOutcome::FencedUnattributed { epoch: 3 });
    assert!(succeeds && said.contains("is Aborting@3"), "{said}");
    assert!(said.contains("rival fence"), "{said}");
    assert!(
        !said.contains("fenced to"),
        "not claimed as this abort's: {said}"
    );
    next(&said);

    let (succeeds, said) = answer(OperatorAbortOutcome::AlreadyAborting { epoch: 3 });
    assert!(succeeds && said.contains("already Aborting@3"), "{said}");
    next(&said);

    let (succeeds, said) = answer(OperatorAbortOutcome::Completed { epoch: 4 });
    assert!(!succeeds && said.contains("abort does not apply to a terminal session"));
    assert!(
        said.contains(&format!(
            "`wyrd mpu expire --upload-id {upload} --metadata-backend redb --data-dir '/x'`"
        )),
        "a Completed session's exit is named, spelled for the store: {said}"
    );

    let (succeeds, said) = answer(OperatorAbortOutcome::NoSuchUpload);
    assert!(!succeeds && said.contains("nothing written"), "{said}");
    assert!(
        said.contains(&format!("upload {upload} is absent")),
        "the answer the stop condition waits for: {said}"
    );

    let (succeeds, said) = answer(OperatorAbortOutcome::AbsentAfterDoubt);
    assert!(!succeeds, "{said}");
    assert!(
        said.contains("possibly fenced and already torn down"),
        "{said}"
    );
    assert!(!said.contains("nothing written"), "{said}");
}

/// The audit line of each answer: `operator-abort-fenced` only for a fence the store
/// acknowledged, `operator-abort-fence-unattributed` for one found landed after an unknown
/// outcome, each with the epoch the session is `Aborting` at, and none where nothing of the
/// abort landed.
#[test]
fn the_operator_abort_audits_only_a_fence_of_its_own_that_landed() {
    let fenced = operator_abort_audit(&OperatorAbortOutcome::Fenced { epoch: 3 }).unwrap();
    assert_eq!((fenced.action, fenced.epoch), ("operator-abort-fenced", 3));
    let unattributed =
        operator_abort_audit(&OperatorAbortOutcome::FencedUnattributed { epoch: 4 }).unwrap();
    assert_eq!(
        (unattributed.action, unattributed.epoch),
        ("operator-abort-fence-unattributed", 4)
    );
    assert!(
        unattributed.message.contains("rival"),
        "{}",
        unattributed.message
    );
    for nothing_landed in [
        OperatorAbortOutcome::AlreadyAborting { epoch: 3 },
        OperatorAbortOutcome::Completed { epoch: 4 },
        OperatorAbortOutcome::NoSuchUpload,
        OperatorAbortOutcome::AbsentAfterDoubt,
    ] {
        assert_eq!(
            operator_abort_audit(&nothing_landed),
            None,
            "{nothing_landed:?}"
        );
    }
}

/// Every answer of the operator expiry, and its exit: 0 while the session carries the
/// authorization, with the one-shot and this upload's own stop condition named then, both
/// spelled for the store; authorization claimed only for an acknowledged commit; "nothing
/// written" never said after a commit whose outcome is unknown; and each refusal naming the
/// state or the clock it found.
#[test]
fn the_operator_expiry_answers_claim_only_what_the_store_showed() {
    let upload = UploadId::new("ab".repeat(16)).unwrap();
    let spelling = store_spelling(MetadataBackend::Redb, "/x").unwrap();
    let answer = |outcome| operator_expire_answer(&upload, "redb at x", &spelling, &outcome);
    let delete =
        "run `wyrd custodian --reap-abandoned-uploads --metadata-backend redb --data-dir '/x'`";
    let stop = format!(
        "until `wyrd mpu expire --upload-id {upload} --metadata-backend redb --data-dir '/x'` \
         answers that upload {upload} is absent"
    );
    let next = |said: &str| {
        assert!(said.contains(delete), "{said}");
        assert!(said.contains(&stop), "{said}");
        assert!(said.contains("BLOCKED"), "{said}");
        assert!(said.contains("answers NoSuchUpload"), "{said}");
    };

    let (succeeds, said) = answer(OperatorExpireOutcome::Authorized { epoch: 4 });
    assert!(
        succeeds && said.contains("its expiry is authorized"),
        "{said}"
    );
    next(&said);

    let (succeeds, said) = answer(OperatorExpireOutcome::AuthorizedUnattributed { epoch: 4 });
    assert!(
        succeeds && said.contains("rival one of the same bytes"),
        "{said}"
    );
    assert!(!said.contains("nothing written"), "{said}");
    next(&said);

    let (succeeds, said) = answer(OperatorExpireOutcome::AlreadyAuthorized { epoch: 4 });
    assert!(succeeds && said.contains("already authorized"), "{said}");
    assert!(said.contains("nothing written"), "{said}");
    next(&said);

    for state in ["Open", "Completing", "Aborting"] {
        let (succeeds, said) = answer(OperatorExpireOutcome::NotCompleted { state, epoch: 2 });
        assert!(!succeeds, "{said}");
        assert!(said.contains(&format!("is {state}@2")), "{said}");
        assert!(said.contains("nothing written"), "{said}");
        assert_eq!(
            said.contains("wyrd mpu abort --upload-id"),
            state != "Aborting",
            "an Open or Completing session is sent to abort: {said}"
        );
    }

    let (succeeds, said) = answer(OperatorExpireOutcome::LocalClock {
        clock_source: "wall".to_owned(),
        epoch: 4,
    });
    assert!(!succeeds && said.contains("\"wall\""), "{said}");
    assert!(said.contains("nothing written"), "{said}");

    let (succeeds, said) = answer(OperatorExpireOutcome::NoSuchUpload);
    assert!(!succeeds && said.contains("nothing written"), "{said}");
    assert!(
        said.contains(&format!("upload {upload} is absent")),
        "the answer the stop condition waits for: {said}"
    );

    let (succeeds, said) = answer(OperatorExpireOutcome::AbsentAfterDoubt);
    assert!(!succeeds, "{said}");
    assert!(
        said.contains("possibly authorized and already ended"),
        "{said}"
    );
    assert!(!said.contains("nothing written"), "{said}");
}

/// The audit line of each expiry answer: `operator-expire-authorized` only for a commit the
/// store acknowledged, `operator-expire-authorized-unattributed` for one found landed after
/// an unknown outcome, and none where nothing of the expiry landed.
#[test]
fn the_operator_expiry_audits_only_a_commit_of_its_own_that_landed() {
    let authorized =
        operator_expire_audit(&OperatorExpireOutcome::Authorized { epoch: 4 }).unwrap();
    assert_eq!(
        (authorized.action, authorized.epoch),
        ("operator-expire-authorized", 4)
    );
    let unattributed =
        operator_expire_audit(&OperatorExpireOutcome::AuthorizedUnattributed { epoch: 5 }).unwrap();
    assert_eq!(
        (unattributed.action, unattributed.epoch),
        ("operator-expire-authorized-unattributed", 5)
    );
    assert!(unattributed.message.contains("rival"));
    for nothing_landed in [
        OperatorExpireOutcome::AlreadyAuthorized { epoch: 4 },
        OperatorExpireOutcome::NotCompleted {
            state: "Open",
            epoch: 0,
        },
        OperatorExpireOutcome::LocalClock {
            clock_source: "wall".to_owned(),
            epoch: 4,
        },
        OperatorExpireOutcome::NoSuchUpload,
        OperatorExpireOutcome::AbsentAfterDoubt,
    ] {
        assert_eq!(
            operator_expire_audit(&nothing_landed),
            None,
            "{nothing_landed:?}"
        );
    }
}
