use super::*;

/// `wyrd mpu`: the operator's multipart session verbs (FU-6, proposal 0016 `:255-262`): `abort`
/// for an `Open` or `Completing` session, `expire` for a `Completed` one (`0016:1905-1908`).
///
/// This is an **interim surface**, under the exception granted on 2026-07-25 because proposal
/// 0008's management plane is not there yet, and it keeps that grant's three terms: its authority
/// is host access to the store (no listener, no network surface, no auth path of its own); each
/// verb takes exactly one `--upload-id` and no bulk or wildcard form; and it moves onto the
/// management API when that lands, its semantics and the records it writes unchanged.
pub(super) fn cmd_mpu(args: &[String]) -> Result<ExitCode, BoxError> {
    match args.first().map(String::as_str) {
        Some("abort") => cmd_mpu_abort(&args[1..]),
        Some("expire") => cmd_mpu_expire(&args[1..]),
        Some(other) => {
            eprintln!("wyrd: unknown mpu verb `{other}`");
            usage();
            Ok(ExitCode::from(2))
        }
        None => {
            usage();
            Ok(ExitCode::from(2))
        }
    }
}

/// The flags `wyrd mpu abort` takes, each at most once and each with a value
/// ([`ParsedArgs::parse_exact`]): no clock-source flag, since the abort judges no clock, and
/// nothing that names more than one session.
const MPU_ABORT_FLAGS: &[&str] = &[
    "upload-id",
    "data-dir",
    "metadata-backend",
    "log-level",
    "log-format",
];

/// `wyrd mpu abort --upload-id <ID> --data-dir <DIR>`: fence one session to `Aborting`, from
/// `Open` or `Completing`, through [`wyrd_core::multipart::abort::operator_abort`], over the
/// store the cluster wrote ([`resolve_backend`]; a redb store must already exist).
///
/// It exits 0 when the session is `Aborting` once it returns — fenced by this run, found so after
/// a commit of it whose outcome is unknown, or already — and 1, naming what it found, when abort
/// does not apply (`Completed`, or no record) or the abort could not settle. It deletes nothing:
/// the teardown is the retirement drain's, and it prints the one-shot that runs it over the same
/// store and the command that says when this upload's teardown is done ([`StoreSpelling`]).
///
/// It writes to the store, so its command line is read strictly rather than guessed at, and every
/// refusal comes before the store is opened: flags only, each of [`MPU_ABORT_FLAGS`] at most once
/// and with a value ([`ParsedArgs::parse_exact`]), so a second `--upload-id` is refused (the grant
/// admits one session per invocation); a stray positional, as `wyrd custodian` refuses one;
/// `--data-dir` on a networked backend, which would read it and then ignore it; and a path the
/// printed commands would carry that resolves to no UTF-8 spelling ([`store_spelling`]). A valued
/// flag with nothing after it at all is refused before that, by the logging pre-parse every
/// command runs, with the usage exit 2 (#531).
///
/// The redb `--data-dir` is made absolute first ([`absolute_path`]), and that one path is the
/// store opened, the store named and the store the printed commands name.
fn cmd_mpu_abort(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse_exact(args, MPU_ABORT_FLAGS).map_err(|refused| {
        format!(
            "wyrd mpu abort: {refused}. It takes --upload-id, --data-dir, --metadata-backend, \
             --log-level and --log-format, each at most once and with a value, and judges no \
             clock; it aborts exactly one session per invocation."
        )
    })?;
    if let Some(stray) = parsed.positional(0) {
        return Err(format!(
            "wyrd mpu abort: unexpected positional argument `{stray}`. This command takes flags \
             only: name the session with --upload-id."
        )
        .into());
    }
    let raw = parsed
        .flag("upload-id")
        .ok_or("wyrd mpu abort: --upload-id ID is required; it names the one session to abort")?;
    let upload = UploadId::new(raw).map_err(|refused| {
        format!(
            "wyrd mpu abort: `{raw}` is not an upload id ({refused}); it names exactly one \
             session, so no pattern or wildcard is accepted"
        )
    })?;
    let backend = resolve_backend(&parsed)?;
    if backend != MetadataBackend::Redb && parsed.flag("data-dir").is_some() {
        return Err(format!(
            "wyrd mpu abort: --data-dir names a local redb store, but the metadata backend is \
             {}, whose address comes from the environment, so the directory would be ignored. \
             Drop --data-dir, or pass --metadata-backend redb.",
            backend.flag_value()
        )
        .into());
    }
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let data_dir = if backend == MetadataBackend::Redb {
        absolute_path("--data-dir", data_dir)?
    } else {
        data_dir.to_owned()
    };
    let store = reaper_store_name(backend, &data_dir);
    let spelling = store_spelling(backend, &data_dir)?;
    let runtime = tokio_runtime()?;
    let outcome = runtime.block_on(operator_abort_over_backend(backend, &data_dir, &upload))?;
    report_operator_abort(&upload, &store, &spelling, &outcome)
}

/// `path`, given as `what` (a flag or an environment variable), made absolute against this
/// process's working directory, as an open of it would resolve it ([`std::path::absolute`]: no
/// symlink followed, nothing on disk read). A `wyrd mpu` verb opens, names or prints that one
/// path, so the commands it prints act on the store it acted on from whatever directory they are
/// run in; a path that resolves to no UTF-8 spelling is refused, before the store is opened, since
/// those commands could not name it.
pub(super) fn absolute_path(what: &str, path: &str) -> Result<String, BoxError> {
    let absolute = std::path::absolute(path)
        .map_err(|fault| format!("wyrd mpu: cannot resolve {what} {path}: {fault}"))?;
    absolute.into_os_string().into_string().map_err(|path| {
        format!(
            "wyrd mpu: {what} resolves to {}, which is not UTF-8, so the commands this verb \
             prints could not name it",
            Path::new(&path).display()
        )
        .into()
    })
}

/// Open the store the cluster wrote for `backend` and run [`operator_abort`] once over it, as
/// [`run_reaper_once_over_backend`] opens it. A redb store must already exist: aborting in a store
/// this command had just created would report a session absent from a store that is not the
/// cluster's.
async fn operator_abort_over_backend(
    backend: MetadataBackend,
    data_dir: &str,
    upload: &UploadId,
) -> Result<OperatorAbortOutcome, BoxError> {
    let outcome = match backend {
        MetadataBackend::Redb => {
            let meta = open_existing_local_meta_redb_for(
                data_dir,
                "wyrd mpu abort",
                "The abort acts on the store a cluster already wrote and creates none.",
            )?;
            operator_abort(&meta, upload).await?
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            operator_abort(&meta, upload).await?
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            operator_abort(&meta, upload).await?
        }
    };
    Ok(outcome)
}

/// Say what an operator abort did, on stderr and on the audit seam, and the exit it ends with:
/// [`operator_abort_answer`], and the audit line [`operator_abort_audit`] names, if any.
fn report_operator_abort(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorAbortOutcome,
) -> Result<ExitCode, BoxError> {
    if let Some(audit) = operator_abort_audit(outcome) {
        tracing::warn!(
            target: "wyrd.mpu",
            action = audit.action,
            upload = upload.as_str(),
            epoch = audit.epoch,
            "{}",
            audit.message
        );
    }
    let (succeeds, said) = operator_abort_answer(upload, store, spelling, outcome);
    if succeeds {
        eprintln!("wyrd mpu abort: {said}");
        Ok(ExitCode::SUCCESS)
    } else {
        Err(format!("mpu abort: {said}").into())
    }
}

/// The audit line of an operator abort ([`operator_abort_audit`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AbortAudit {
    /// The line's `action` field.
    pub(super) action: &'static str,
    /// The epoch the session is `Aborting` at.
    pub(super) epoch: u64,
    /// What the line says.
    pub(super) message: &'static str,
}

/// The audit line for `outcome`: one wherever a fence of this abort may be what put the session
/// at `Aborting` — `operator-abort-fenced` for a fence the store acknowledged,
/// `operator-abort-fence-unattributed` for one found landed after an unknown outcome, which a
/// rival fence of the same bytes would leave the same — and none where nothing of it landed.
pub(super) fn operator_abort_audit(outcome: &OperatorAbortOutcome) -> Option<AbortAudit> {
    match *outcome {
        OperatorAbortOutcome::Fenced { epoch } => Some(AbortAudit {
            action: "operator-abort-fenced",
            epoch,
            message: "an operator fenced an upload session to Aborting",
        }),
        OperatorAbortOutcome::FencedUnattributed { epoch } => Some(AbortAudit {
            action: "operator-abort-fence-unattributed",
            epoch,
            message: "an upload session is Aborting after an operator's fence of it whose \
                      outcome was unknown: that fence or a rival one of the same bytes landed",
        }),
        OperatorAbortOutcome::AlreadyAborting { .. }
        | OperatorAbortOutcome::Completed { .. }
        | OperatorAbortOutcome::NoSuchUpload
        | OperatorAbortOutcome::AbsentAfterDoubt => None,
    }
}

/// What `wyrd mpu abort` says for `outcome` over `store`, and whether it exits 0. It does while
/// the session is `Aborting`, and then names what to run next, both spelled for the store
/// ([`StoreSpelling::command`]): the teardown one-shot, and when to stop running it. That is a
/// condition on **this** upload — this same abort, run again, answering it absent — because a
/// one-shot pass reports on the whole store: another held session makes every pass `BLOCKED`
/// (exit 1) while this upload's teardown goes on. A pass that holds **this** upload will hold it
/// again, so that one sends the operator to the custodian over the whole fleet instead. It says
/// the abort fenced only for a commit the store acknowledged, and "nothing written" only where no
/// fence of it can have landed.
pub(super) fn operator_abort_answer(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorAbortOutcome,
) -> (bool, String) {
    let teardown = spelling.command("custodian --reap-abandoned-uploads");
    let probe = spelling.command(&format!("mpu abort --upload-id {upload}"));
    let then = format!(
        "its teardown is the custodian's: run `{teardown}`, pass after pass, until `{probe}` \
         answers that upload {upload} is absent (its record mpu:{upload} deleted). A pass reports \
         on the whole store: one that is BLOCKED by held lines naming only other uploads has not \
         stalled this one, but one whose held lines name upload {upload} (a partial-fleet hold, \
         say) will not clear by repeating that metadata-only one-shot: stop it, and run the \
         custodian over the same store without --reap-abandoned-uploads, with --endpoints, \
         --ids and --failure-domains for the whole fleet"
    );
    match outcome {
        OperatorAbortOutcome::Fenced { epoch } => (
            true,
            format!(
                "upload {upload} fenced to Aborting@{epoch} with its retirement obligations \
                 [store: {store}]; {then}"
            ),
        ),
        OperatorAbortOutcome::FencedUnattributed { epoch } => (
            true,
            format!(
                "upload {upload} is Aborting@{epoch}, as a fence of this abort leaves it, but \
                 the store could not report that fence's outcome: this abort or a rival fence of \
                 the same bytes put it, with the same obligations [store: {store}]; {then}"
            ),
        ),
        OperatorAbortOutcome::AlreadyAborting { epoch } => (
            true,
            format!(
                "upload {upload} is already Aborting@{epoch}; nothing written [store: {store}]; \
                 {then}"
            ),
        ),
        OperatorAbortOutcome::Completed { epoch } => (
            false,
            format!(
                "upload {upload} is Completed@{epoch}, a terminal session: abort does not apply \
                 to a terminal session; nothing written [store: {store}]. If the custodian's \
                 reaper does not own its clock, so that no window will ever end it, authorize \
                 its expiry instead: `{}`",
                spelling.command(&format!("mpu expire --upload-id {upload}"))
            ),
        ),
        OperatorAbortOutcome::NoSuchUpload => (
            false,
            format!(
                "upload {upload} is absent: no session record mpu:{upload}, so there is nothing \
                 to abort; nothing written [store: {store}]"
            ),
        ),
        OperatorAbortOutcome::AbsentAfterDoubt => (
            false,
            format!(
                "upload {upload} is absent, read after a fence commit of this abort whose outcome \
                 the store could not report: possibly fenced and already torn down, and nothing \
                 is left to abort [store: {store}]"
            ),
        ),
    }
}

/// The flags `wyrd mpu expire` takes: exactly [`MPU_ABORT_FLAGS`], each at most once and with a
/// value ([`ParsedArgs::parse_exact`]). No clock-source flag: the clock the expiry judges
/// against is the one the deployed reaper is built with
/// ([`wyrd_core::multipart::WALL_CLOCK_SOURCE`], read inside [`operator_expire`]), and a flag
/// would be a second source of it.
const MPU_EXPIRE_FLAGS: &[&str] = MPU_ABORT_FLAGS;

/// `wyrd mpu expire --upload-id <ID> --data-dir <DIR>`: authorize the terminal delete of one
/// `Completed` session whose clock the custodian's reaper does not own, through
/// [`wyrd_core::multipart::expire::operator_expire`], over the store the cluster wrote
/// ([`resolve_backend`]; a redb store must already exist). FU-6's second verb (`0016:1905-1908`):
/// such a session's tombstone window is measured on a clock no custodian judges, and abort does
/// not apply to a terminal session.
///
/// It exits 0 when the session carries the authorization once it returns — written by this run,
/// found so after a commit of it whose outcome is unknown, or already — and 1, naming what it
/// found, when expiry does not apply (a session that is not `Completed`, one under the reaper's
/// own clock, or no record) or the expiry could not settle. It deletes nothing: the delete is the
/// retirement drain's, on its own schedule and with all its preconditions, and it prints the
/// one-shot that runs it over the same store and the command that says when this upload is gone
/// ([`StoreSpelling`]).
///
/// Its command line is read as strictly as `wyrd mpu abort`'s ([`cmd_mpu_abort`]), every refusal
/// before the store is opened: flags only, each of [`MPU_EXPIRE_FLAGS`] at most once and with a
/// value, so a second `--upload-id` is refused; a stray positional; `--data-dir` on a networked
/// backend; and a path the printed commands would carry that resolves to no UTF-8 spelling.
fn cmd_mpu_expire(args: &[String]) -> Result<ExitCode, BoxError> {
    let parsed = ParsedArgs::parse_exact(args, MPU_EXPIRE_FLAGS).map_err(|refused| {
        format!(
            "wyrd mpu expire: {refused}. It takes --upload-id, --data-dir, --metadata-backend, \
             --log-level and --log-format, each at most once and with a value, and no clock \
             source (it judges against the clock the custodian's reaper owns); it authorizes \
             exactly one session per invocation."
        )
    })?;
    if let Some(stray) = parsed.positional(0) {
        return Err(format!(
            "wyrd mpu expire: unexpected positional argument `{stray}`. This command takes flags \
             only: name the session with --upload-id."
        )
        .into());
    }
    let raw = parsed.flag("upload-id").ok_or(
        "wyrd mpu expire: --upload-id ID is required; it names the one session to authorize",
    )?;
    let upload = UploadId::new(raw).map_err(|refused| {
        format!(
            "wyrd mpu expire: `{raw}` is not an upload id ({refused}); it names exactly one \
             session, so no pattern or wildcard is accepted"
        )
    })?;
    let backend = resolve_backend(&parsed)?;
    if backend != MetadataBackend::Redb && parsed.flag("data-dir").is_some() {
        return Err(format!(
            "wyrd mpu expire: --data-dir names a local redb store, but the metadata backend is \
             {}, whose address comes from the environment, so the directory would be ignored. \
             Drop --data-dir, or pass --metadata-backend redb.",
            backend.flag_value()
        )
        .into());
    }
    let data_dir = parsed.flag("data-dir").unwrap_or(DEFAULT_DATA_DIR);
    let data_dir = if backend == MetadataBackend::Redb {
        absolute_path("--data-dir", data_dir)?
    } else {
        data_dir.to_owned()
    };
    let store = reaper_store_name(backend, &data_dir);
    let spelling = store_spelling(backend, &data_dir)?;
    let runtime = tokio_runtime()?;
    let outcome = runtime.block_on(operator_expire_over_backend(backend, &data_dir, &upload))?;
    report_operator_expire(&upload, &store, &spelling, &outcome)
}

/// Open the store the cluster wrote for `backend` and run [`operator_expire`] once over it, as
/// [`operator_abort_over_backend`] opens it: a redb store must already exist.
async fn operator_expire_over_backend(
    backend: MetadataBackend,
    data_dir: &str,
    upload: &UploadId,
) -> Result<OperatorExpireOutcome, BoxError> {
    let outcome = match backend {
        MetadataBackend::Redb => {
            let meta = open_existing_local_meta_redb_for(
                data_dir,
                "wyrd mpu expire",
                "The expiry acts on the store a cluster already wrote and creates none.",
            )?;
            operator_expire(&meta, upload).await?
        }
        #[cfg(feature = "tikv")]
        MetadataBackend::Tikv => {
            let meta = open_tikv_meta().await?;
            operator_expire(&meta, upload).await?
        }
        #[cfg(feature = "fdb")]
        MetadataBackend::Fdb => {
            let meta = open_fdb_meta().await?;
            operator_expire(&meta, upload).await?
        }
    };
    Ok(outcome)
}

/// Say what an operator expiry did, on stderr and on the audit seam, and the exit it ends with:
/// [`operator_expire_answer`], and the audit line [`operator_expire_audit`] names, if any.
fn report_operator_expire(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorExpireOutcome,
) -> Result<ExitCode, BoxError> {
    if let Some(audit) = operator_expire_audit(outcome) {
        tracing::warn!(
            target: "wyrd.mpu",
            action = audit.action,
            upload = upload.as_str(),
            epoch = audit.epoch,
            "{}",
            audit.message
        );
    }
    let (succeeds, said) = operator_expire_answer(upload, store, spelling, outcome);
    if succeeds {
        eprintln!("wyrd mpu expire: {said}");
        Ok(ExitCode::SUCCESS)
    } else {
        Err(format!("mpu expire: {said}").into())
    }
}

/// The audit line for `outcome`: one wherever a commit of this expiry may be what put the
/// authorization on the session — `operator-expire-authorized` for one the store acknowledged,
/// `operator-expire-authorized-unattributed` for one found landed after an unknown outcome,
/// which a rival expiry of the same bytes would leave the same — and none where nothing of it
/// landed. The line's shape is the abort's ([`AbortAudit`]).
pub(super) fn operator_expire_audit(outcome: &OperatorExpireOutcome) -> Option<AbortAudit> {
    match *outcome {
        OperatorExpireOutcome::Authorized { epoch } => Some(AbortAudit {
            action: "operator-expire-authorized",
            epoch,
            message: "an operator authorized the expiry of a Completed upload session",
        }),
        OperatorExpireOutcome::AuthorizedUnattributed { epoch } => Some(AbortAudit {
            action: "operator-expire-authorized-unattributed",
            epoch,
            message: "a Completed upload session carries an expiry authorization after an \
                      operator's commit of it whose outcome was unknown: that commit or a rival \
                      one of the same bytes landed",
        }),
        OperatorExpireOutcome::AlreadyAuthorized { .. }
        | OperatorExpireOutcome::NotCompleted { .. }
        | OperatorExpireOutcome::LocalClock { .. }
        | OperatorExpireOutcome::NoSuchUpload
        | OperatorExpireOutcome::AbsentAfterDoubt => None,
    }
}

/// What `wyrd mpu expire` says for `outcome` over `store`, and whether it exits 0. It does while
/// the session carries the authorization, and then names what to run next, both spelled for the
/// store ([`StoreSpelling::command`]): the one-shot whose terminal delete ends the session, and
/// when to stop running it — this same expiry, run again, answering the upload absent. It says
/// the expiry authorized only for a commit the store acknowledged, and "nothing written" only
/// where no commit of it can have landed.
pub(super) fn operator_expire_answer(
    upload: &UploadId,
    store: &str,
    spelling: &StoreSpelling,
    outcome: &OperatorExpireOutcome,
) -> (bool, String) {
    let delete = spelling.command("custodian --reap-abandoned-uploads");
    let probe = spelling.command(&format!("mpu expire --upload-id {upload}"));
    let then = format!(
        "the custodian ends it: run `{delete}`, pass after pass, until `{probe}` answers that \
         upload {upload} is absent (its record mpu:{upload} deleted and its admission slot \
         released). The delete waits until no retire: obligation names the session and its \
         owned staging entries are gone; once it lands, a retried Complete of this upload \
         answers NoSuchUpload rather than the recorded publication. A pass reports on the whole \
         store: one that is BLOCKED by held lines naming only other uploads has not stalled \
         this one, but held lines naming upload {upload} will not clear by repeating the \
         one-shot, and say what needs repair"
    );
    match outcome {
        OperatorExpireOutcome::Authorized { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch}, and its expiry is authorized \
                 [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::AuthorizedUnattributed { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch} with its expiry authorized, as a commit of \
                 this expiry leaves it, but the store could not report that commit's outcome: \
                 this expiry or a rival one of the same bytes put it [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::AlreadyAuthorized { epoch } => (
            true,
            format!(
                "upload {upload} is Completed@{epoch}, and its expiry was already authorized; \
                 nothing written [store: {store}]; {then}"
            ),
        ),
        OperatorExpireOutcome::NotCompleted { state, epoch } => {
            let exit = if *state == "Aborting" {
                "an Aborting session's teardown is the custodian's, and reads no clock, so there \
                 is nothing to authorize"
                    .to_owned()
            } else {
                format!(
                    "a session that has not completed is ended by `{}`",
                    spelling.command(&format!("mpu abort --upload-id {upload}"))
                )
            };
            (
                false,
                format!(
                    "upload {upload} is {state}@{epoch}: expire applies only to a Completed \
                     session; nothing written [store: {store}]; {exit}"
                ),
            )
        }
        OperatorExpireOutcome::LocalClock {
            clock_source,
            epoch,
        } => (
            false,
            format!(
                "upload {upload} is Completed@{epoch} under clock_source {clock_source:?}, the \
                 clock the custodian's reaper owns: its tombstone window is the custodian's to \
                 judge, so expire does not apply; nothing written [store: {store}]"
            ),
        ),
        OperatorExpireOutcome::NoSuchUpload => (
            false,
            format!(
                "upload {upload} is absent: no session record mpu:{upload}, so there is nothing \
                 to expire; nothing written [store: {store}]"
            ),
        ),
        OperatorExpireOutcome::AbsentAfterDoubt => (
            false,
            format!(
                "upload {upload} is absent, read after an authorization commit of this expiry \
                 whose outcome the store could not report: possibly authorized and already \
                 ended, and nothing is left to expire [store: {store}]"
            ),
        ),
    }
}
