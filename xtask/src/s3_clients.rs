//! `cargo xtask s3-client-conformance`: **the Alpha S3 gate** (#512, epic #513).
//!
//! Brings up the canonical single-zone stack (`deploy/small-multi-node-fdb/`), runs the stock
//! client matrix against its S3 gateways, tears the stack down and fails when any case failed.
//! The clients are aws-cli v2 and boto3, both pinned in the image
//! `deploy/s3-client-conformance/` builds, and they run in a container on the stack's own
//! network: a run depends on neither the host's clients nor a published port (the stack runs
//! under an override, `deploy/s3-client-conformance/gate.compose.yml`, that publishes none).
//!
//! The matrix (`deploy/s3-client-conformance/matrix.py`) runs in phases, one container run
//! each, so that this runner can change the stack between them:
//!
//! 1. `wait`: the gateways answer and an object round-trips.
//! 2. `main`: the everyday workflows, with every D server up.
//! 3. `degraded`: after [`unrecoverable_victims`] are stopped, so that no chunk has `k`
//!    fragments left and a GET must answer a structured `503` (#464).
//! 4. `recovered`: after they are started again.
//!
//! Every phase runs even when an earlier one had failing cases, so one run names every gap.
//! On-demand and nightly, never part of `ci`: it needs Docker, builds the multi-GB `wyrd:fdb`
//! image and takes minutes. It is not `wyrd-validate` (proposal 0017), which checks correctness
//! against a model through `aws-sdk-s3`; this asks whether the stock clients work.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::process::Command;

use crate::{docker_available, finalize_panic_safe, finish_integration, is_ci, print_step};

/// The stack the gate runs against: the canonical single-zone stack (`deploy/README.md`).
const COMPOSE_FILE: &str = "deploy/small-multi-node-fdb/docker-compose.yml";
/// The override a gate run lays over the stack file. It takes every published host port off
/// the stack (the clients reach the gateways over the stack's network, and a port on the host
/// could only collide), and it declares the multipart reaper on the gateways (#668), which the
/// stack's custodians run and the stack file does not declare yet.
const GATE_OVERRIDE_FILE: &str = "deploy/s3-client-conformance/gate.compose.yml";
/// The build context of the pinned client image.
const CLIENTS_CONTEXT: &str = "deploy/s3-client-conformance";
/// The compose project a run uses unless [`PROJECT_ENV`] names another. Its own name, so
/// teardown (`down -v`) touches nothing a hand-started stack or another task owns.
const DEFAULT_PROJECT: &str = "wyrd-s3-client-conformance";
/// Overrides [`DEFAULT_PROJECT`], for a host where that name is taken. A project that already
/// has containers or volumes is refused ([`refuse_existing_project`]).
const PROJECT_ENV: &str = "WYRD_S3_CLIENTS_PROJECT";
/// The network the compose file declares; compose names it `<project>_cluster`.
const NETWORK: &str = "cluster";
/// The gateway the matrix drives, and a second one for its read-through-another-gateway case,
/// by their names on the stack's network.
const ENDPOINT: &str = "http://gateway0:8080";
const ENDPOINT_ALT: &str = "http://gateway1:8080";
/// The stack's test credentials and region (the compose file's gateway `environment`).
const ACCESS_KEY: &str = "wyrd-test";
const SECRET_KEY: &str = "wyrd-test-secret";
const REGION: &str = "us-east-1";
/// The stack's erasure code, `rs(6,3)` over nine D servers in nine failure domains: every
/// chunk has one fragment on every D server.
const EC_PARITY: usize = 3;

/// One step of a run, in order ([`plan`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// Run one phase of the matrix in the client container.
    Phase(&'static str),
    /// Stop [`unrecoverable_victims`].
    StopVictims,
    /// Start them again.
    StartVictims,
}

/// The steps after the stack is ready. The D servers are stopped only around the `degraded`
/// phase and are started again before anything else runs.
pub(crate) fn plan() -> [Step; 5] {
    [
        Step::Phase("main"),
        Step::StopVictims,
        Step::Phase("degraded"),
        Step::StartVictims,
        Step::Phase("recovered"),
    ]
}

/// The D-server services stopped for the `degraded` phase: one more than the code's parity, so
/// every chunk is left with `k - 1` fragments, which is the fewest that cannot be rebuilt.
pub(crate) fn unrecoverable_victims() -> Vec<String> {
    (0..=EC_PARITY).map(|i| format!("dserver{i}")).collect()
}

/// The compose project name for a run: `raw` ([`PROJECT_ENV`]) when set, else
/// [`DEFAULT_PROJECT`]. A set value compose would not take as a project name is refused, never
/// replaced: the caller chose it to keep a run apart from something else on the host.
pub(crate) fn project_name(raw: Option<String>) -> Result<String, String> {
    let Some(name) = raw.filter(|name| !name.is_empty()) else {
        return Ok(DEFAULT_PROJECT.to_string());
    };
    let first_ok = name
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
    let rest_ok = name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if first_ok && rest_ok {
        Ok(name)
    } else {
        Err(format!(
            "{PROJECT_ENV}={name:?} is not a compose project name (lower-case letters, digits, \
             `-` and `_`, starting with a letter or digit)"
        ))
    }
}

/// Refuse to run in a compose project that already has containers or volumes, given the ids
/// of its containers ([`existing_containers`]) and the names of its volumes
/// ([`existing_volumes`]), one per line. The run ends with `down -v`, which would destroy that
/// stack's containers and its data, and a stack stopped with a plain `down` still has its
/// volumes; the project name alone does not say the stack is this task's to remove.
pub(crate) fn refuse_existing_project(
    project: &str,
    container_ids: &str,
    volume_names: &str,
) -> Result<(), String> {
    let containers = container_ids.split_whitespace().count();
    let volumes = volume_names.split_whitespace().count();
    if containers == 0 && volumes == 0 {
        return Ok(());
    }
    Err(format!(
        "compose project `{project}` already has {containers} container(s) and {volumes} \
         volume(s), and this run would remove them when it ends. If they are a killed run's \
         leftovers, remove them with `{}`; otherwise name another project with {PROJECT_ENV}",
        teardown_by_hand(project)
    ))
}

/// The command, run from the workspace root, that removes a run's stack and its volumes. It
/// names both compose files: with no container left, compose finds a project's volumes only
/// through them.
fn teardown_by_hand(project: &str) -> String {
    format!(
        "docker compose -p {project} -f {COMPOSE_FILE} -f {GATE_OVERRIDE_FILE} down -v \
         --remove-orphans"
    )
}

/// The tag of the client image a run builds.
pub(crate) fn clients_image(project: &str) -> String {
    format!("{project}-clients:local")
}

/// `docker run` arguments for one phase of the matrix: on the stack's network, with the stack's
/// test credentials, removed when it exits.
pub(crate) fn phase_run_args(project: &str, phase: &str) -> Vec<String> {
    let env = [
        ("WYRD_S3_ENDPOINT", ENDPOINT),
        ("WYRD_S3_ENDPOINT_ALT", ENDPOINT_ALT),
        ("AWS_ACCESS_KEY_ID", ACCESS_KEY),
        ("AWS_SECRET_ACCESS_KEY", SECRET_KEY),
        ("AWS_DEFAULT_REGION", REGION),
    ];
    let mut args = vec![
        "run".to_string(),
        "--rm".to_string(),
        "--network".to_string(),
        format!("{project}_{NETWORK}"),
    ];
    for (key, value) in env {
        args.push("-e".to_string());
        args.push(format!("{key}={value}"));
    }
    args.push(clients_image(project));
    args.push(phase.to_string());
    args
}

/// Run the gate. See the module docs.
pub fn run() -> Result<(), String> {
    if !docker_available() {
        if is_ci() {
            return Err(
                "docker is not available but is required for the S3 client conformance run".into(),
            );
        }
        eprintln!(
            "warning: docker not available; skipping the S3 client conformance run locally. \
             Install Docker (and the compose plugin) to run it."
        );
        return Ok(());
    }
    let project = project_name(std::env::var(PROJECT_ENV).ok())?;
    let compose = crate::workspace_root().join(COMPOSE_FILE);
    let compose = compose.to_string_lossy().to_string();

    // Held until this function returns, teardown included.
    let _reservation = reserve_project(&project)?;
    // A run tears down only what it brought up. A project that already has containers or
    // volumes is somebody's stack (a hand-started one, perhaps stopped, or a killed run's
    // leftovers): refuse it, never remove it.
    refuse_existing_project(
        &project,
        &existing_containers(&project, &compose)?,
        &existing_volumes(&project)?,
    )?;
    finalize_panic_safe(
        || run_against_stack(&project, &compose),
        |result| {
            finish_integration(
                result,
                || capture_logs(&project, &compose),
                || {
                    let down = ["down", "-v", "--remove-orphans"];
                    if let Err(e) = compose_cmd(&project, &compose, &down) {
                        eprintln!(
                            "warning: teardown failed ({e}); remove the stack by hand: `{}`",
                            teardown_by_hand(&project)
                        );
                    }
                },
            )
        },
    )?;
    println!(
        "\nxtask s3-client-conformance: every case of the aws-cli + boto3 matrix passed \
         (the Alpha S3 gate)"
    );
    Ok(())
}

fn run_against_stack(project: &str, compose: &str) -> Result<(), String> {
    let image = clients_image(project);
    let context = crate::workspace_root().join(CLIENTS_CONTEXT);
    docker(&["build", "-t", &image, &context.to_string_lossy()])?;
    compose_cmd(project, compose, &["up", "-d", "--build"])?;
    configure_fdb(project, compose)?;
    run_phase(project, "wait")
        .map_err(|e| format!("the stack did not become ready, so no case ran: {e}"))?;

    let victims = unrecoverable_victims();
    let victims: Vec<&str> = victims.iter().map(String::as_str).collect();
    let mut failed = Vec::new();
    for step in plan() {
        match step {
            Step::Phase(phase) => {
                if run_phase(project, phase).is_err() {
                    failed.push(phase);
                }
            }
            Step::StopVictims => {
                let mut args = vec!["stop", "-t", "5"];
                args.extend_from_slice(&victims);
                compose_cmd(project, compose, &args)?;
            }
            Step::StartVictims => {
                let mut args = vec!["start"];
                args.extend_from_slice(&victims);
                compose_cmd(project, compose, &args)?;
            }
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "the S3 client matrix has failing cases in phase(s) {}: see the FAIL lines above",
            failed.join(", ")
        ))
    }
}

/// Run one phase of the matrix in the client container; `Err` when any of its cases failed.
fn run_phase(project: &str, phase: &str) -> Result<(), String> {
    println!("\n==> s3-client-conformance: phase `{phase}`");
    let args = phase_run_args(project, phase);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    docker(&args)
}

/// Create the stack's FoundationDB database, which a fresh cluster lacks
/// (`configure new double ssd`, as `deploy/README.md` has an operator do by hand). The
/// `fdbserver` processes come up asynchronously, so the command is retried for a bounded time.
fn configure_fdb(project: &str, compose: &str) -> Result<(), String> {
    const ATTEMPTS: u32 = 30;
    let configure = [
        "exec",
        "-T",
        "fdb0",
        "fdbcli",
        // Bounds one attempt: without a quorum of coordinators `fdbcli` would wait for good.
        "--timeout",
        "10",
        "--exec",
        "configure new double ssd",
    ];
    for attempt in 1..=ATTEMPTS {
        if compose_cmd(project, compose, &configure).is_ok() {
            return Ok(());
        }
        eprintln!(
            "xtask s3-client-conformance: FoundationDB not configurable yet (attempt \
             {attempt}/{ATTEMPTS})"
        );
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    Err(format!(
        "FoundationDB did not accept `configure new double ssd` in {ATTEMPTS} attempts"
    ))
}

/// Save the stack's container logs before teardown destroys them, under
/// `target/s3-client-conformance-logs/`, where the workflow's failure step picks them up.
fn capture_logs(project: &str, compose: &str) {
    let mut args = compose_base_args(project, compose);
    args.extend_from_slice(&["logs", "--no-color", "--timestamps"]);
    let out = match Command::new("docker")
        .args(args)
        .current_dir(crate::workspace_root())
        .output()
    {
        Ok(out) => out,
        Err(e) => {
            eprintln!("warning: failed to capture container logs: {e}");
            return;
        }
    };
    let dir = crate::workspace_root()
        .join("target")
        .join("s3-client-conformance-logs");
    let path = dir.join("docker-compose.log");
    let mut captured = out.stdout;
    captured.extend_from_slice(&out.stderr);
    match std::fs::create_dir_all(&dir).and_then(|()| std::fs::write(&path, &captured)) {
        Ok(()) => eprintln!("container logs saved to {}", path.display()),
        Err(e) => eprintln!("warning: could not write {}: {e}", path.display()),
    }
}

/// The ids of every container, running or not, that `project` already has.
fn existing_containers(project: &str, compose: &str) -> Result<String, String> {
    let mut args = compose_base_args(project, compose);
    args.extend_from_slice(&["ps", "--all", "--quiet"]);
    docker_stdout(&args)
}

/// The names of every volume whose name holds `<project>_`, the prefix compose gives a
/// project's volumes, so a stack stopped without `-v` is seen too. Matched by name, not by
/// compose's label: `up` adopts a volume of the right name whoever made it, and `down -v`
/// then deletes it. The match is loose on purpose, since a volume too many only refuses a run.
fn existing_volumes(project: &str) -> Result<String, String> {
    let name = format!("name={project}_");
    docker_stdout(&["volume", "ls", "--quiet", "--filter", &name])
}

/// The label of a reservation volume that names the run holding it.
const RESERVATION_LABEL: &str = "wyrd.s3-client-conformance.run";

/// The volume that reserves `project`. Its name does not hold `<project>_`, so it is none of the
/// project's own ([`existing_volumes`]), and `down -v` leaves it alone.
fn reservation_volume(project: &str) -> String {
    format!("{project}-reservation")
}

/// A run's hold on its compose project ([`reserve_project`]), given up when dropped.
struct Reservation {
    volume: String,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Err(e) = docker_stdout(&["volume", "rm", &self.volume]) {
            eprintln!(
                "warning: could not release the run's reservation ({e}); remove it by hand: \
                 `docker volume rm {}`",
                self.volume
            );
        }
    }
}

/// Reserve `project` on the Docker daemon for as long as the returned value lives, so that two
/// runs never share a stack: each would pass the empty-project check before the other creates
/// a container, and then tear the other's stack down.
///
/// The reservation is a volume labelled with this run's token. The daemon creates a name once:
/// creating it again answers the volume that exists, its label unchanged. So whoever reads its
/// own token back holds the project, whatever host, container or temp directory the other run
/// has. A killed run leaves the volume behind, as it leaves its stack, and the next run is
/// refused until both are removed by hand.
fn reserve_project(project: &str) -> Result<Reservation, String> {
    // Random, since two runs can have the same pid, in two containers say. `RandomState` is the
    // standard library's own source of random keys.
    let random = RandomState::new().build_hasher().finish();
    let token = format!("{}-{random:016x}", std::process::id());
    let volume = reservation_volume(project);
    let label = format!("{RESERVATION_LABEL}={token}");
    docker_stdout(&["volume", "create", "--label", &label, &volume])?;
    let format = format!("{{{{index .Labels \"{RESERVATION_LABEL}\"}}}}");
    let holder = docker_stdout(&["volume", "inspect", "--format", &format, &volume])?;
    refuse_reserved_project(project, &token, holder.trim())?;
    Ok(Reservation { volume })
}

/// Refuse a project whose reservation names a run other than `token`'s.
fn refuse_reserved_project(project: &str, token: &str, holder: &str) -> Result<(), String> {
    if holder == token {
        return Ok(());
    }
    Err(format!(
        "another s3-client-conformance run holds compose project `{project}`; wait for it, or \
         name another project with {PROJECT_ENV}. If that run was killed, remove what it left \
         with `{}` and then `docker volume rm {}`",
        teardown_by_hand(project),
        reservation_volume(project)
    ))
}

/// The standard output of `docker …`, or the command's failure.
fn docker_stdout(args: &[&str]) -> Result<String, String> {
    let out = Command::new("docker")
        .args(args)
        .current_dir(crate::workspace_root())
        .output()
        .map_err(|e| format!("failed to spawn docker: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        Err(format!(
            "`docker {}` failed with {}: {}",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

/// The arguments every compose call of a run starts with: the project, the stack file, and the
/// gate's override. A relative `-f` path is read from the workspace root,
/// where [`docker`] runs.
fn compose_base_args<'a>(project: &'a str, compose: &'a str) -> Vec<&'a str> {
    vec![
        "compose",
        "-p",
        project,
        "-f",
        compose,
        "-f",
        GATE_OVERRIDE_FILE,
    ]
}

/// `docker compose -p <project> -f <file> -f <override> …` from the workspace root, echoed first.
fn compose_cmd(project: &str, compose: &str, args: &[&str]) -> Result<(), String> {
    let mut full = compose_base_args(project, compose);
    full.extend_from_slice(args);
    docker(&full)
}

/// `docker …` from the workspace root, echoed first.
fn docker(args: &[&str]) -> Result<(), String> {
    let mut display = vec!["docker"];
    display.extend_from_slice(args);
    print_step(&display);
    let status = Command::new("docker")
        .args(args)
        .current_dir(crate::workspace_root())
        .status()
        .map_err(|e| format!("failed to spawn docker: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("`{}` failed with {status}", display.join(" ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(rel: &str) -> String {
        let path = crate::workspace_root().join(rel);
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    }

    #[test]
    fn the_d_servers_are_down_only_for_the_degraded_phase() {
        let steps = plan();
        let at = |step: Step| steps.iter().position(|s| *s == step).expect("step in plan");
        assert!(at(Step::Phase("main")) < at(Step::StopVictims));
        assert_eq!(at(Step::StopVictims) + 1, at(Step::Phase("degraded")));
        assert_eq!(at(Step::Phase("degraded")) + 1, at(Step::StartVictims));
        assert_eq!(at(Step::StartVictims) + 1, at(Step::Phase("recovered")));
    }

    #[test]
    fn the_victims_leave_every_chunk_one_fragment_short_of_k() {
        // rs(6,3), one fragment per D server: parity + 1 stopped servers leave k - 1.
        let victims = unrecoverable_victims();
        assert_eq!(victims.len(), EC_PARITY + 1);
        assert_eq!(crate::DSERVER_COUNT - victims.len(), 6 - 1);
        let compose = read(COMPOSE_FILE);
        for victim in &victims {
            assert!(
                compose.contains(&format!("\n  {victim}:\n")),
                "{COMPOSE_FILE} declares no service `{victim}`"
            );
        }
    }

    #[test]
    fn the_plan_runs_exactly_the_phases_the_matrix_defines() {
        let matrix = read("deploy/s3-client-conformance/matrix.py");
        for step in plan() {
            if let Step::Phase(phase) = step {
                assert!(
                    matrix.contains(&format!("@case(\"{phase}\", ")),
                    "matrix.py registers no case in phase `{phase}`"
                );
            }
        }
        assert!(matrix.contains("CASES = {\"main\": [], \"degraded\": [], \"recovered\": []}"));
    }

    #[test]
    fn a_phase_runs_on_the_stacks_network_with_its_credentials() {
        let args = phase_run_args("p", "main");
        let joined = args.join(" ");
        assert!(joined.starts_with("run --rm --network p_cluster "));
        assert!(joined.ends_with(" p-clients:local main"));
        // The endpoints, credentials and region are the ones the stack's gateways take.
        let compose = read(COMPOSE_FILE);
        for (service, endpoint) in [("gateway0", ENDPOINT), ("gateway1", ENDPOINT_ALT)] {
            assert_eq!(endpoint, format!("http://{service}:8080"));
            assert!(compose.contains(&format!("\n  {service}:\n")));
        }
        assert!(compose.contains("\"--s3-listen\", \"0.0.0.0:8080\""));
        assert!(compose.contains(&format!("WYRD_S3_ACCESS_KEY: \"{ACCESS_KEY}\"")));
        assert!(compose.contains(&format!("WYRD_S3_SECRET_KEY: \"{SECRET_KEY}\"")));
        assert!(compose.contains(&format!("\"--region\", \"{REGION}\"")));
        assert!(compose.contains(&format!("\n  {NETWORK}:\n")));
        assert!(args.contains(&format!("AWS_ACCESS_KEY_ID={ACCESS_KEY}")));
        assert!(args.contains(&format!("AWS_SECRET_ACCESS_KEY={SECRET_KEY}")));
    }

    /// The names of the top-level `services:` entries of a compose file that have a `ports:`
    /// key, read from the file's two-space layout.
    fn services_with_ports(compose: &str) -> Vec<String> {
        let mut in_services = false;
        let mut current = None;
        let mut found = Vec::new();
        for line in compose.lines() {
            if !line.starts_with(' ') && !line.starts_with('#') && !line.is_empty() {
                in_services = line == "services:";
                continue;
            }
            if !in_services {
                continue;
            }
            let service = line
                .strip_prefix("  ")
                .filter(|rest| !rest.starts_with([' ', '#']))
                .and_then(|rest| rest.strip_suffix(':'));
            if let Some(name) = service {
                current = Some(name.to_string());
            } else if line.starts_with("    ports:") {
                found.extend(current.clone());
            }
        }
        found
    }

    #[test]
    fn the_override_takes_every_published_port_off_the_stack() {
        let published = services_with_ports(&read(COMPOSE_FILE));
        assert_eq!(published.len(), 15, "3 etcd + 9 D servers + 3 gateways");
        let overlay = read(GATE_OVERRIDE_FILE);
        assert_eq!(services_with_ports(&overlay), published);
        let resets = overlay.matches("\n    ports: !reset []\n").count();
        assert_eq!(resets, published.len(), "every entry resets the list");
        assert!(compose_base_args("p", "stack.yml").ends_with(&["-f", GATE_OVERRIDE_FILE]));
    }

    #[test]
    fn every_gateway_of_a_gate_run_declares_the_multipart_reaper() {
        // Undeclared, every multipart verb answers 503 (#668) and the matrix's large uploads
        // cannot pass. The declaration is true of the stack: it has custodians, and a deployed
        // custodian runs the reaper on every pass.
        let overlay = read(GATE_OVERRIDE_FILE);
        for gateway in ["gateway0", "gateway1", "gateway2"] {
            let declared = format!(
                "\n  {gateway}:\n    ports: !reset []\n    environment:\n      \
                 WYRD_S3_MULTIPART_REAPER_DEPLOYED: \"true\"\n"
            );
            assert!(overlay.contains(&declared), "{gateway} does not declare it");
        }
        let stack = read(COMPOSE_FILE);
        for custodian in ["custodian0", "custodian1", "custodian2"] {
            assert!(stack.contains(&format!("\n  {custodian}:\n")));
        }
        assert_eq!(stack.matches("command: [\"custodian\", ").count(), 3);
    }

    #[test]
    fn the_project_name_defaults_and_refuses_what_compose_would_not_take() {
        assert_eq!(project_name(None).unwrap(), DEFAULT_PROJECT);
        assert_eq!(project_name(Some(String::new())).unwrap(), DEFAULT_PROJECT);
        assert_eq!(project_name(Some("wyrd-512".into())).unwrap(), "wyrd-512");
        for bad in ["Wyrd", "-lead", "a b", "a/b", "a.b"] {
            assert!(project_name(Some(bad.into())).is_err(), "{bad:?} accepted");
        }
    }

    #[test]
    fn a_project_that_already_has_containers_is_refused_never_removed() {
        assert!(refuse_existing_project("p", "", "").is_ok());
        assert!(refuse_existing_project("p", "\n", "\n").is_ok());
        let refused = refuse_existing_project("p", "3f2a\n9c1b\n", "").unwrap_err();
        assert!(
            refused.contains("2 container(s) and 0 volume(s)"),
            "{refused}"
        );
        assert!(refused.contains(PROJECT_ENV), "{refused}");
        // A stack stopped with a plain `down` has no container left, and still has its data.
        let stopped = refuse_existing_project("p", "", "p_fdb0-data\n").unwrap_err();
        assert!(
            stopped.contains("0 container(s) and 1 volume(s)"),
            "{stopped}"
        );
    }

    #[test]
    fn a_project_is_held_only_by_the_run_its_reservation_names() {
        assert!(refuse_reserved_project("p", "7-100", "7-100").is_ok());
        // A rival's token, and a volume of that name this gate did not label.
        for holder in ["7-200", ""] {
            let refused = refuse_reserved_project("p", "7-100", holder).unwrap_err();
            assert!(
                refused.contains("another s3-client-conformance run"),
                "{refused}"
            );
            assert!(
                refused.contains("`docker volume rm p-reservation`"),
                "{refused}"
            );
        }
        // Not one of the project's volumes, which `down -v` removes and a run is refused over.
        assert!(!reservation_volume("p").contains("p_"));
    }

    /// The reservation itself, on a real daemon. Ignored because `ci` needs no Docker; run it with
    /// `cargo test -p xtask -- --ignored a_project_is_reserved_by_one_run_at_a_time`.
    #[test]
    #[ignore = "needs a Docker daemon"]
    fn a_project_is_reserved_by_one_run_at_a_time() {
        let project = format!("xtask-test-{}", std::process::id());
        let runs: Vec<_> = std::thread::scope(|scope| {
            let runs: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| reserve_project(&project)))
                .collect();
            runs.into_iter().map(|run| run.join().unwrap()).collect()
        });
        assert_eq!(runs.iter().filter(|run| run.is_ok()).count(), 1);
        drop(runs);
        reserve_project(&project).expect("free again once the first run is over");
    }

    #[test]
    fn the_clients_are_pinned() {
        let dockerfile = read("deploy/s3-client-conformance/Dockerfile");
        let from: Vec<&str> = dockerfile
            .lines()
            .filter(|line| line.starts_with("FROM "))
            .collect();
        assert_eq!(from.len(), 1);
        assert!(
            from[0].contains("@sha256:"),
            "the base image is not pinned by digest: {}",
            from[0]
        );
        assert!(dockerfile.contains("--require-hashes"));
        assert!(dockerfile.contains("AWSCLI_SHA256_x86_64="));
        let locked = read("deploy/s3-client-conformance/requirements.txt");
        for line in locked.lines() {
            let unhashed_pin = !line.starts_with(['#', ' ']) && !line.is_empty();
            if unhashed_pin {
                assert!(
                    line.contains("==") && line.ends_with('\\'),
                    "requirements.txt line is not an exact pin with hashes: {line}"
                );
            }
        }
        assert!(locked.contains("\nboto3=="));
    }
}
