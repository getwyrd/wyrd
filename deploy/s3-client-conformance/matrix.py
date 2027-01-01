"""The S3 client-conformance matrix: stock aws-cli and boto3 against a running Wyrd stack (#512).

This is the measurement of the Alpha S3 bar (epic #513): the everyday object workflows, end to
end, with the two clients as they ship. It is not a correctness tester (that is `wyrd-validate`,
proposal 0017, which drives `aws-sdk-s3` against a model): it asks whether the commands people
type work, whether the bytes that come back are the bytes that went in, and whether a failure
carries the S3 error code and status a client can act on.

`cargo xtask s3-client-conformance` runs it, one phase per container run:

    wait        the stack answers and an object round-trips (readiness, not a case)
    main        every case that needs a whole stack
    degraded    enough D servers are stopped that no chunk can be rebuilt (#464)
    recovered   the D servers are back

Every case runs, a failed one does not stop the phase, and the phase exits non-zero when any
case failed. There is no list of known failures: a case that fails is a gap.
"""

import hashlib
import http.client
import json
import os
import random
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError

ENDPOINT = os.environ["WYRD_S3_ENDPOINT"]
# A second gateway of the same stack, for the read-through-another-gateway case.
ENDPOINT_ALT = os.environ.get("WYRD_S3_ENDPOINT_ALT", ENDPOINT)
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")

MIB = 1 << 20
# aws-cli and boto3 both switch to multipart (upload and copy) at 8 MiB and use 8 MiB parts.
MULTIPART_THRESHOLD = 8 * MIB

B_CLI = "conf-awscli"
B_BOTO = "conf-boto3"
B_RAW = "conf-raw"
# Written in `main`, read in `degraded` and `recovered`.
B_DURABLE = "conf-durable"
DURABLE_KEY = "survivor.bin"
DURABLE_SIZE = 3 * MIB + 11

CASES = {"main": [], "degraded": [], "recovered": []}


def case(phase, name):
    def register(fn):
        CASES[phase].append((name, fn))
        return fn

    return register


# ---------------------------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------------------------


def blob(seed, size):
    """`size` deterministic bytes: the same in every phase and every run."""
    return random.Random(seed).randbytes(size)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def etag_of(data):
    """The ETag Wyrd gives an object or part written in one piece: the quoted hex SHA-256 of its
    bytes (ADR-0047). S3 promises no particular digest there, and neither client assumes MD5."""
    return '"' + sha(data) + '"'


def multipart_etag_of(parts):
    """The ETag of a multipart object: the hex SHA-256 of the parts' raw digests joined in
    order, then `-` and the number of parts (architecture section 5)."""
    joined = b"".join(hashlib.sha256(part).digest() for part in parts)
    return f'"{sha(joined)}-{len(parts)}"'


def sha_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(MIB), b""):
            digest.update(block)
    return digest.hexdigest()


def write_file(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def equal(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got!r}, want {want!r}")


def client(endpoint=ENDPOINT):
    return boto3.client("s3", endpoint_url=endpoint, region_name=REGION)


S3 = client()


def aws(*args, expect_ok=True):
    """Run `aws --endpoint-url <stack> <args>`; on `expect_ok` a non-zero exit fails the case."""
    cmd = ["aws", "--endpoint-url", ENDPOINT, *args]
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    if expect_ok and done.returncode != 0:
        raise AssertionError(
            f"`{' '.join(cmd)}` exited {done.returncode}: {done.stderr.strip()[-600:]}"
        )
    return done


def aws_json(*args):
    return json.loads(aws(*args, "--output", "json").stdout or "{}")


def aws_fails(code, *args):
    """`aws <args>` must fail and name `code` (an S3 error code, or the bare status of a
    response that has no body: `404` for HEAD, `304`)."""
    done = aws(*args, expect_ok=False)
    check(done.returncode != 0, f"`aws {' '.join(args)}` succeeded, want {code}")
    check(
        f"({code})" in done.stderr,
        f"`aws {' '.join(args)}` failed without ({code}): {done.stderr.strip()[-600:]}",
    )
    return done


def boto_fails(code, status, call, *args, **kwargs):
    """`call` must raise a ClientError with this error code and HTTP status."""
    try:
        result = call(*args, **kwargs)
    except ClientError as e:
        got = (
            e.response["Error"]["Code"],
            e.response["ResponseMetadata"]["HTTPStatusCode"],
        )
        equal(got, (code, status), f"{call.__name__} error")
        return e
    # A streamed answer is only a success once its body has arrived.
    body = result.get("Body") if isinstance(result, dict) else None
    if body is not None:
        try:
            body.read()
        except Exception as e:  # noqa: BLE001 - reported, whatever it is
            raise AssertionError(
                f"{call.__name__}: want {status} {code}, got "
                f"{result['ResponseMetadata']['HTTPStatusCode']} and then a cut body ({e})"
            ) from e
    raise AssertionError(f"{call.__name__} succeeded, want {status} {code}")


def get_bytes(bucket, key, s3=None, **kwargs):
    return (s3 or S3).get_object(Bucket=bucket, Key=key, **kwargs)["Body"].read()


def keys_under(bucket, prefix=""):
    pages = S3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return [o["Key"] for page in pages for o in page.get("Contents", [])]


def signed_raw(method, signed_target, wire_target, body=b""):
    """Send one SigV4-signed request whose query is spelled `wire_target` on the wire.

    No stock client percent-encodes a parameter NAME, so the #491 vectors are built here: the
    request is signed by botocore for `signed_target` (the decoded spelling, which is what SigV4
    canonicalises to) and sent with `wire_target` as its request line.
    """
    request = AWSRequest(method=method, url=ENDPOINT + signed_target, data=body)
    credentials = boto3.Session().get_credentials().get_frozen_credentials()
    S3SigV4Auth(credentials, "s3", REGION).add_auth(request)
    url = urllib.parse.urlsplit(ENDPOINT)
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=60)
    try:
        connection.request(method, wire_target, body=body, headers=dict(request.headers))
        response = connection.getresponse()
        return response.status, response.read().decode("utf-8", "replace")
    finally:
        connection.close()


def until(deadline_secs, what, attempt):
    """Retry `attempt` until it returns, for at most `deadline_secs`; re-raise its last error."""
    deadline = time.monotonic() + deadline_secs
    while True:
        try:
            return attempt()
        except Exception as e:  # noqa: BLE001 - any failure is "not yet"
            if time.monotonic() >= deadline:
                raise AssertionError(f"{what}: not within {deadline_secs}s: {e}") from e
            time.sleep(3)


# ---------------------------------------------------------------------------------------------
# main: aws-cli
# ---------------------------------------------------------------------------------------------


@case("main", "awscli/bucket-create-head-list")
def _(tmp):
    aws("s3", "mb", f"s3://{B_CLI}")
    aws("s3api", "head-bucket", "--bucket", B_CLI)
    check(B_CLI in aws("s3", "ls").stdout, f"`aws s3 ls` does not list {B_CLI}")
    names = [b["Name"] for b in aws_json("s3api", "list-buckets")["Buckets"]]
    check(B_CLI in names, f"list-buckets does not name {B_CLI}: {names}")


@case("main", "awscli/bucket-errors")
def _(tmp):
    aws_fails("404", "s3api", "head-bucket", "--bucket", "conf-no-such-bucket")
    aws_fails("NoSuchBucket", "s3", "ls", "s3://conf-no-such-bucket")
    aws_fails("BucketAlreadyOwnedByYou", "s3api", "create-bucket", "--bucket", B_CLI)
    aws_fails("InvalidBucketName", "s3api", "create-bucket", "--bucket", "Conf_Bad")


@case("main", "awscli/put-head-get")
def _(tmp):
    # One byte run that is not a whole number of the stack's 1 MiB chunks.
    data = blob("cli-small", MIB + 17)
    src = write_file(tmp / "small.bin", data)
    aws("s3", "cp", str(src), f"s3://{B_CLI}/obj/small.bin")
    head = aws_json("s3api", "head-object", "--bucket", B_CLI, "--key", "obj/small.bin")
    equal(head["ContentLength"], len(data), "head-object ContentLength")
    equal(head["ETag"], etag_of(data), "head-object ETag")
    check("LastModified" in head, "head-object has no LastModified")
    aws("s3", "cp", f"s3://{B_CLI}/obj/small.bin", str(tmp / "small.out"))
    equal(sha_file(tmp / "small.out"), sha(data), "round trip sha256")


@case("main", "awscli/put-get-empty")
def _(tmp):
    src = write_file(tmp / "empty.bin", b"")
    aws("s3", "cp", str(src), f"s3://{B_CLI}/obj/empty.bin")
    head = aws_json("s3api", "head-object", "--bucket", B_CLI, "--key", "obj/empty.bin")
    equal(head["ContentLength"], 0, "head-object ContentLength")
    aws("s3", "cp", f"s3://{B_CLI}/obj/empty.bin", str(tmp / "empty.out"))
    equal((tmp / "empty.out").read_bytes(), b"", "round trip bytes")


@case("main", "awscli/key-with-special-characters")
def _(tmp):
    key = "special/with space/ünï+c&d=e.txt"
    data = blob("cli-special", 4097)
    src = write_file(tmp / "special.bin", data)
    aws("s3", "cp", str(src), f"s3://{B_CLI}/{key}")
    listed = aws_json(
        "s3api", "list-objects-v2", "--bucket", B_CLI, "--prefix", "special/"
    )
    equal([o["Key"] for o in listed["Contents"]], [key], "listed key")
    aws("s3", "cp", f"s3://{B_CLI}/{key}", str(tmp / "special.out"))
    equal(sha_file(tmp / "special.out"), sha(data), "round trip sha256")


@case("main", "awscli/get-missing-key")
def _(tmp):
    out = tmp / "missing.out"
    aws_fails(
        "NoSuchKey", "s3api", "get-object", "--bucket", B_CLI, "--key", "no/such", str(out)
    )
    aws_fails("404", "s3api", "head-object", "--bucket", B_CLI, "--key", "no/such")
    aws_fails("404", "s3", "cp", f"s3://{B_CLI}/no/such", str(out))
    check(not out.exists(), "a failed download left a file behind")


LIST_KEYS = ["list/a/1", "list/a/2", "list/b/1", "list/b/2", "list/c"]


@case("main", "awscli/list-v2")
def _(tmp):
    src = write_file(tmp / "list.bin", b"listed")
    for key in LIST_KEYS:
        aws("s3", "cp", str(src), f"s3://{B_CLI}/{key}")
    base = ["s3api", "list-objects-v2", "--bucket", B_CLI, "--prefix", "list/"]
    paged = aws_json(*base, "--page-size", "2")
    equal([o["Key"] for o in paged["Contents"]], LIST_KEYS, "paginated keys")
    first = aws_json(*base, "--max-keys", "2", "--no-paginate")
    equal(first["IsTruncated"], True, "first page IsTruncated")
    check(first.get("NextContinuationToken"), "a truncated page has no continuation token")
    rolled = aws_json(*base, "--delimiter", "/")
    equal(
        [p["Prefix"] for p in rolled["CommonPrefixes"]],
        ["list/a/", "list/b/"],
        "common prefixes",
    )
    equal([o["Key"] for o in rolled["Contents"]], ["list/c"], "keys beside the prefixes")
    lines = aws("s3", "ls", f"s3://{B_CLI}/list/", "--recursive").stdout.splitlines()
    equal([line.split()[-1] for line in lines], LIST_KEYS, "`aws s3 ls --recursive`")


@case("main", "awscli/list-v1")
def _(tmp):
    base = ["s3api", "list-objects", "--bucket", B_CLI, "--prefix", "list/"]
    paged = aws_json(*base, "--page-size", "2")
    equal([o["Key"] for o in paged["Contents"]], LIST_KEYS, "paginated keys")
    first = aws_json(*base, "--max-keys", "2", "--no-paginate")
    equal(first["IsTruncated"], True, "first page IsTruncated")


def cli_copy(tmp, name, size):
    data = blob(f"cli-copy-{name}", size)
    src = write_file(tmp / f"copy-{name}.bin", data)
    aws("s3", "cp", str(src), f"s3://{B_CLI}/copy/{name}.src")
    aws("s3", "cp", f"s3://{B_CLI}/copy/{name}.src", f"s3://{B_CLI}/copy/{name}.dst")
    aws("s3", "cp", f"s3://{B_CLI}/copy/{name}.dst", str(tmp / f"copy-{name}.out"))
    equal(sha_file(tmp / f"copy-{name}.out"), sha(data), "copied object sha256")
    equal(sha(get_bytes(B_CLI, f"copy/{name}.src")), sha(data), "source after the copy")


@case("main", "awscli/copy-under-multipart-threshold")
def _(tmp):
    cli_copy(tmp, "under", MULTIPART_THRESHOLD - 1)


@case("main", "awscli/copy-at-multipart-threshold")
def _(tmp):
    # Exactly 8 MiB: the smallest object aws-cli copies in parts (UploadPartCopy, #1284).
    cli_copy(tmp, "at", MULTIPART_THRESHOLD)


@case("main", "awscli/copy-over-multipart-threshold")
def _(tmp):
    cli_copy(tmp, "over", 2 * MULTIPART_THRESHOLD + 12345)


@case("main", "awscli/multipart-upload")
def _(tmp):
    # aws-cli's default large upload: 8 MiB parts, so three parts here.
    data = blob("cli-multipart", 2 * MULTIPART_THRESHOLD + 4 * MIB + 7)
    src = write_file(tmp / "multipart.bin", data)
    aws("s3", "cp", str(src), f"s3://{B_CLI}/obj/multipart.bin")
    head = aws_json("s3api", "head-object", "--bucket", B_CLI, "--key", "obj/multipart.bin")
    equal(head["ContentLength"], len(data), "head-object ContentLength")
    check(head["ETag"].endswith('-3"'), f"not a 3-part multipart ETag: {head['ETag']}")
    aws("s3", "cp", f"s3://{B_CLI}/obj/multipart.bin", str(tmp / "multipart.out"))
    equal(sha_file(tmp / "multipart.out"), sha(data), "round trip sha256")
    uploads = aws_json("s3api", "list-multipart-uploads", "--bucket", B_CLI)
    check(not uploads.get("Uploads"), f"a finished upload is still listed: {uploads}")


@case("main", "awscli/range-get")
def _(tmp):
    data = blob("cli-small", MIB + 17)
    size = len(data)
    base = ["s3api", "get-object", "--bucket", B_CLI, "--key", "obj/small.bin"]
    out = tmp / "range.out"
    for spec, want in [
        ("bytes=100-1099", (100, 1099)),
        (f"bytes={MIB - 5}-", (MIB - 5, size - 1)),
        ("bytes=-500", (size - 500, size - 1)),
    ]:
        got = aws_json(*base, "--range", spec, str(out))
        first, last = want
        equal(got["ContentRange"], f"bytes {first}-{last}/{size}", f"{spec} ContentRange")
        equal(sha_file(out), sha(data[first : last + 1]), f"{spec} bytes")
    aws_fails("InvalidRange", *base, "--range", f"bytes={size + 10}-", str(out))


@case("main", "awscli/conditional-get")
def _(tmp):
    data = blob("cli-small", MIB + 17)
    etag = etag_of(data)
    base = ["s3api", "get-object", "--bucket", B_CLI, "--key", "obj/small.bin"]
    out = tmp / "conditional.out"
    aws(*base, "--if-match", etag, str(out))
    equal(sha_file(out), sha(data), "If-Match on the current ETag")
    aws_fails("304", *base, "--if-none-match", etag, str(out))
    aws_fails("PreconditionFailed", *base, "--if-match", '"0"', str(out))
    aws_fails("304", *base, "--if-modified-since", "2099-01-01T00:00:00Z", str(out))
    aws_fails(
        "PreconditionFailed", *base, "--if-unmodified-since", "2000-01-01T00:00:00Z", str(out)
    )


@case("main", "awscli/delete")
def _(tmp):
    src = write_file(tmp / "delete.bin", b"to be deleted")
    aws("s3", "cp", str(src), f"s3://{B_CLI}/delete/one")
    aws("s3", "rm", f"s3://{B_CLI}/delete/one")
    aws_fails("404", "s3api", "head-object", "--bucket", B_CLI, "--key", "delete/one")
    # Deleting a key that is not there succeeds, as on S3.
    aws("s3api", "delete-object", "--bucket", B_CLI, "--key", "delete/never-there")


@case("main", "awscli/bulk-delete")
def _(tmp):
    src = write_file(tmp / "bulk.bin", b"bulk")
    keys = [f"bulk/{i}" for i in range(5)]
    for key in keys:
        aws("s3", "cp", str(src), f"s3://{B_CLI}/{key}")
    spec = {"Objects": [{"Key": k} for k in keys[:3] + ["bulk/never-there"]]}
    done = aws_json("s3api", "delete-objects", "--bucket", B_CLI, "--delete", json.dumps(spec))
    equal(
        sorted(d["Key"] for d in done["Deleted"]),
        sorted(keys[:3] + ["bulk/never-there"]),
        "Deleted",
    )
    check(not done.get("Errors"), f"delete-objects reported errors: {done.get('Errors')}")
    equal(keys_under(B_CLI, "bulk/"), keys[3:], "keys left")


@case("main", "awscli/sync")
def _(tmp):
    tree = {
        "top.txt": blob("sync-top", 1000),
        "empty": b"",
        "nested/deep/a.bin": blob("sync-a", 300_000),
        "nested/b.bin": blob("sync-b", MIB + 1),
        # Over the multipart threshold, so sync's own large-file path runs too.
        "big.bin": blob("sync-big", MULTIPART_THRESHOLD + MIB),
    }
    local = tmp / "sync-src"
    # `sync` uploads a file whose mtime is later than the object's LastModified, which the
    # gateway reports in whole seconds: a file written in the second it is uploaded would look
    # newer. The tree is dated an hour back, so "unchanged" does not depend on timing.
    an_hour_ago = time.time() - 3600
    for name, data in tree.items():
        os.utime(write_file(local / name, data), (an_hour_ago, an_hour_ago))
    remote = f"s3://{B_CLI}/sync/"
    aws("s3", "sync", str(local), remote)
    equal(keys_under(B_CLI, "sync/"), sorted(f"sync/{n}" for n in tree), "synced keys")
    back = tmp / "sync-back"
    aws("s3", "sync", remote, str(back))
    for name, data in tree.items():
        equal(sha_file(back / name), sha(data), f"{name} after sync down")
    again = aws("s3", "sync", str(local), remote)
    equal(again.stdout.strip(), "", "a second sync of an unchanged tree transfers nothing")
    # One file changed, one removed: `--delete` carries both to the bucket.
    tree["top.txt"] = blob("sync-top-v2", 2000)
    write_file(local / "top.txt", tree["top.txt"])
    (local / "nested/b.bin").unlink()
    del tree["nested/b.bin"]
    aws("s3", "sync", str(local), remote, "--delete")
    equal(keys_under(B_CLI, "sync/"), sorted(f"sync/{n}" for n in tree), "keys after --delete")
    equal(sha(get_bytes(B_CLI, "sync/top.txt")), sha(tree["top.txt"]), "changed file")


@case("main", "awscli/mv")
def _(tmp):
    data = blob("cli-mv", 2 * MIB + 3)
    src = write_file(tmp / "mv.bin", data)
    aws("s3", "mv", str(src), f"s3://{B_CLI}/mv/a")
    check(not src.exists(), "`aws s3 mv` left the local source in place")
    aws("s3", "mv", f"s3://{B_CLI}/mv/a", f"s3://{B_CLI}/mv/b")
    aws_fails("404", "s3api", "head-object", "--bucket", B_CLI, "--key", "mv/a")
    equal(sha(get_bytes(B_CLI, "mv/b")), sha(data), "moved object sha256")
    aws("s3", "mv", f"s3://{B_CLI}/mv/b", str(tmp / "mv.out"))
    equal(sha_file(tmp / "mv.out"), sha(data), "moved-down file sha256")
    equal(keys_under(B_CLI, "mv/"), [], "keys left after the moves")


@case("main", "awscli/mv-large-object")
def _(tmp):
    # 8 MiB and more moves through a multipart copy (UploadPartCopy, #1284).
    data = blob("cli-mv-large", MULTIPART_THRESHOLD + 3 * MIB)
    src = write_file(tmp / "mv-large.bin", data)
    aws("s3", "cp", str(src), f"s3://{B_CLI}/mvl/a")
    aws("s3", "mv", f"s3://{B_CLI}/mvl/a", f"s3://{B_CLI}/mvl/b")
    equal(keys_under(B_CLI, "mvl/"), ["mvl/b"], "keys after the move")
    equal(sha(get_bytes(B_CLI, "mvl/b")), sha(data), "moved object sha256")


@case("main", "awscli/rm-recursive")
def _(tmp):
    check(keys_under(B_CLI, "list/"), "nothing under list/ to remove")
    others = [key for key in keys_under(B_CLI) if not key.startswith("list/")]
    check(others, "no key outside list/ to tell a prefix removal from an emptied bucket")
    aws("s3", "rm", f"s3://{B_CLI}/list/", "--recursive")
    equal(keys_under(B_CLI), others, "keys after rm --recursive of list/")


@case("main", "awscli/bucket-delete")
def _(tmp):
    aws_fails("BucketNotEmpty", "s3", "rb", f"s3://{B_CLI}")
    aws("s3", "rb", f"s3://{B_CLI}", "--force")
    aws_fails("404", "s3api", "head-bucket", "--bucket", B_CLI)
    check(B_CLI not in aws("s3", "ls").stdout, "a removed bucket is still listed")


# ---------------------------------------------------------------------------------------------
# main: boto3
# ---------------------------------------------------------------------------------------------


@case("main", "boto3/bucket-create-head-list")
def _(tmp):
    S3.create_bucket(Bucket=B_BOTO)
    S3.head_bucket(Bucket=B_BOTO)
    names = [b["Name"] for b in S3.list_buckets()["Buckets"]]
    check(B_BOTO in names, f"list_buckets does not name {B_BOTO}: {names}")


@case("main", "boto3/bucket-errors")
def _(tmp):
    boto_fails("404", 404, S3.head_bucket, Bucket="conf-no-such-bucket")
    boto_fails("NoSuchBucket", 404, S3.list_objects_v2, Bucket="conf-no-such-bucket")
    boto_fails("NoSuchBucket", 404, S3.put_object, Bucket="conf-no-such-bucket", Key="k")
    boto_fails("NoSuchBucket", 404, S3.delete_bucket, Bucket="conf-no-such-bucket")
    boto_fails("BucketAlreadyOwnedByYou", 409, S3.create_bucket, Bucket=B_BOTO)


@case("main", "boto3/put-head-get")
def _(tmp):
    data = blob("boto-small", 2 * MIB + 5)
    put = S3.put_object(Bucket=B_BOTO, Key="obj/small", Body=data)
    equal(put["ETag"], etag_of(data), "put_object ETag")
    head = S3.head_object(Bucket=B_BOTO, Key="obj/small")
    equal(head["ContentLength"], len(data), "head_object ContentLength")
    equal(head["ETag"], etag_of(data), "head_object ETag")
    got = S3.get_object(Bucket=B_BOTO, Key="obj/small")
    equal(got["ContentLength"], len(data), "get_object ContentLength")
    equal(sha(got["Body"].read()), sha(data), "round trip sha256")
    # Overwrite: the new bytes and the new ETag replace the old.
    newer = blob("boto-small-v2", 999)
    S3.put_object(Bucket=B_BOTO, Key="obj/small", Body=newer)
    equal(sha(get_bytes(B_BOTO, "obj/small")), sha(newer), "bytes after overwrite")
    equal(S3.head_object(Bucket=B_BOTO, Key="obj/small")["ETag"], etag_of(newer), "ETag")


@case("main", "boto3/put-get-empty")
def _(tmp):
    S3.put_object(Bucket=B_BOTO, Key="obj/empty", Body=b"")
    equal(S3.head_object(Bucket=B_BOTO, Key="obj/empty")["ContentLength"], 0, "ContentLength")
    equal(get_bytes(B_BOTO, "obj/empty"), b"", "round trip bytes")


@case("main", "boto3/content-type")
def _(tmp):
    S3.put_object(Bucket=B_BOTO, Key="obj/typed", Body=b"{}", ContentType="application/json")
    head = S3.head_object(Bucket=B_BOTO, Key="obj/typed")
    equal(head["ContentType"], "application/json", "head_object ContentType")
    got = S3.get_object(Bucket=B_BOTO, Key="obj/typed")
    equal(got["ContentType"], "application/json", "get_object ContentType")


@case("main", "boto3/get-missing-key")
def _(tmp):
    boto_fails("NoSuchKey", 404, S3.get_object, Bucket=B_BOTO, Key="no/such")
    boto_fails("404", 404, S3.head_object, Bucket=B_BOTO, Key="no/such")


@case("main", "boto3/list-v2")
def _(tmp):
    for key in LIST_KEYS:
        S3.put_object(Bucket=B_BOTO, Key=key, Body=b"listed")
    pager = S3.get_paginator("list_objects_v2")
    pages = list(
        pager.paginate(Bucket=B_BOTO, Prefix="list/", PaginationConfig={"PageSize": 2})
    )
    equal(len(pages), 3, "pages of two for five keys")
    equal([o["Key"] for p in pages for o in p["Contents"]], LIST_KEYS, "paginated keys")
    equal([p["KeyCount"] for p in pages], [2, 2, 1], "KeyCount per page")
    rolled = S3.list_objects_v2(Bucket=B_BOTO, Prefix="list/", Delimiter="/")
    equal(
        [p["Prefix"] for p in rolled["CommonPrefixes"]],
        ["list/a/", "list/b/"],
        "common prefixes",
    )
    equal([o["Key"] for o in rolled["Contents"]], ["list/c"], "keys beside the prefixes")
    after = S3.list_objects_v2(Bucket=B_BOTO, Prefix="list/", StartAfter="list/b/1")
    equal([o["Key"] for o in after["Contents"]], LIST_KEYS[3:], "StartAfter")
    first = after["Contents"][0]
    equal(first["Size"], 6, "listed Size")
    equal(first["ETag"], etag_of(b"listed"), "listed ETag")
    equal(S3.list_objects_v2(Bucket=B_BOTO, Prefix="nothing/")["KeyCount"], 0, "empty prefix")


@case("main", "boto3/list-v1")
def _(tmp):
    pager = S3.get_paginator("list_objects")
    pages = list(
        pager.paginate(Bucket=B_BOTO, Prefix="list/", PaginationConfig={"PageSize": 2})
    )
    equal([o["Key"] for p in pages for o in p["Contents"]], LIST_KEYS, "paginated keys")
    marked = S3.list_objects(Bucket=B_BOTO, Prefix="list/", Marker="list/b/1")
    equal([o["Key"] for o in marked["Contents"]], LIST_KEYS[3:], "Marker")


@case("main", "boto3/copy-object")
def _(tmp):
    data = blob("boto-copy", 3 * MIB + 1)
    S3.put_object(Bucket=B_BOTO, Key="copy/src", Body=data)
    copied = S3.copy_object(
        Bucket=B_BOTO, Key="copy/dst", CopySource={"Bucket": B_BOTO, "Key": "copy/src"}
    )
    equal(copied["CopyObjectResult"]["ETag"], etag_of(data), "CopyObjectResult ETag")
    equal(sha(get_bytes(B_BOTO, "copy/dst")), sha(data), "copied object sha256")
    boto_fails(
        "NoSuchKey",
        404,
        S3.copy_object,
        Bucket=B_BOTO,
        Key="copy/never",
        CopySource={"Bucket": B_BOTO, "Key": "copy/no-such-source"},
    )


@case("main", "boto3/copy-managed-under-multipart-threshold")
def _(tmp):
    data = blob("boto-copy-under", MULTIPART_THRESHOLD - 1)
    S3.put_object(Bucket=B_BOTO, Key="copy/under.src", Body=data)
    S3.copy({"Bucket": B_BOTO, "Key": "copy/under.src"}, B_BOTO, "copy/under.dst")
    equal(sha(get_bytes(B_BOTO, "copy/under.dst")), sha(data), "copied object sha256")


@case("main", "boto3/copy-managed-over-multipart-threshold")
def _(tmp):
    # boto3's managed copy goes multipart (UploadPartCopy, #1284) at 8 MiB.
    data = blob("boto-copy-over", 2 * MULTIPART_THRESHOLD + 321)
    S3.put_object(Bucket=B_BOTO, Key="copy/over.src", Body=data)
    S3.copy({"Bucket": B_BOTO, "Key": "copy/over.src"}, B_BOTO, "copy/over.dst")
    equal(sha(get_bytes(B_BOTO, "copy/over.dst")), sha(data), "copied object sha256")


@case("main", "boto3/delete-and-bulk-delete")
def _(tmp):
    keys = [f"bulk/{i}" for i in range(6)]
    for key in keys:
        S3.put_object(Bucket=B_BOTO, Key=key, Body=b"bulk")
    S3.delete_object(Bucket=B_BOTO, Key=keys[0])
    boto_fails("NoSuchKey", 404, S3.get_object, Bucket=B_BOTO, Key=keys[0])
    S3.delete_object(Bucket=B_BOTO, Key="bulk/never-there")
    named = keys[1:3] + ["bulk/never-there"]
    done = S3.delete_objects(
        Bucket=B_BOTO, Delete={"Objects": [{"Key": k} for k in named]}
    )
    equal(sorted(d["Key"] for d in done["Deleted"]), sorted(named), "Deleted")
    check(not done.get("Errors"), f"delete_objects reported errors: {done.get('Errors')}")
    quiet = S3.delete_objects(
        Bucket=B_BOTO, Delete={"Objects": [{"Key": keys[3]}], "Quiet": True}
    )
    check(not quiet.get("Deleted"), f"a quiet delete listed its keys: {quiet.get('Deleted')}")
    check(not quiet.get("Errors"), f"a quiet delete reported errors: {quiet.get('Errors')}")
    equal(keys_under(B_BOTO, "bulk/"), keys[4:], "keys left")


@case("main", "boto3/upload-file-multipart")
def _(tmp):
    data = blob("boto-multipart", 2 * MULTIPART_THRESHOLD + 2 * MIB + 9)
    src = write_file(tmp / "boto-multipart.bin", data)
    config = TransferConfig(
        multipart_threshold=MULTIPART_THRESHOLD, multipart_chunksize=MULTIPART_THRESHOLD
    )
    S3.upload_file(str(src), B_BOTO, "obj/multipart", Config=config)
    head = S3.head_object(Bucket=B_BOTO, Key="obj/multipart")
    equal(head["ContentLength"], len(data), "head_object ContentLength")
    check(head["ETag"].endswith('-3"'), f"not a 3-part multipart ETag: {head['ETag']}")
    # download_file fetches a large object as parallel ranged GETs.
    S3.download_file(B_BOTO, "obj/multipart", str(tmp / "boto-multipart.out"), Config=config)
    equal(sha_file(tmp / "boto-multipart.out"), sha(data), "round trip sha256")


@case("main", "boto3/multipart-by-hand")
def _(tmp):
    key = "obj/by-hand"
    parts = [blob("hand-1", 5 * MIB), blob("hand-2", 5 * MIB + 1), blob("hand-3", 1234)]
    upload = S3.create_multipart_upload(Bucket=B_BOTO, Key=key)["UploadId"]
    open_uploads = S3.list_multipart_uploads(Bucket=B_BOTO).get("Uploads", [])
    check(
        any(u["UploadId"] == upload for u in open_uploads),
        "an open upload is not in list_multipart_uploads",
    )
    etags = []
    for number, body in enumerate(parts, start=1):
        sent = S3.upload_part(
            Bucket=B_BOTO, Key=key, UploadId=upload, PartNumber=number, Body=body
        )
        equal(sent["ETag"], etag_of(body), f"part {number} ETag")
        etags.append(sent["ETag"])
    listed = S3.list_parts(Bucket=B_BOTO, Key=key, UploadId=upload)["Parts"]
    equal(
        [(p["PartNumber"], p["Size"]) for p in listed],
        [(n, len(body)) for n, body in enumerate(parts, start=1)],
        "list_parts",
    )
    boto_fails(
        "InvalidPart",
        400,
        S3.complete_multipart_upload,
        Bucket=B_BOTO,
        Key=key,
        UploadId=upload,
        MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": '"0"'}]},
    )
    S3.complete_multipart_upload(
        Bucket=B_BOTO,
        Key=key,
        UploadId=upload,
        MultipartUpload={
            "Parts": [{"PartNumber": n, "ETag": e} for n, e in enumerate(etags, start=1)]
        },
    )
    equal(sha(get_bytes(B_BOTO, key)), sha(b"".join(parts)), "assembled object sha256")
    equal(
        S3.head_object(Bucket=B_BOTO, Key=key)["ETag"],
        multipart_etag_of(parts),
        "multipart ETag",
    )

    aborted = S3.create_multipart_upload(Bucket=B_BOTO, Key="obj/aborted")["UploadId"]
    S3.upload_part(
        Bucket=B_BOTO, Key="obj/aborted", UploadId=aborted, PartNumber=1, Body=b"part"
    )
    S3.abort_multipart_upload(Bucket=B_BOTO, Key="obj/aborted", UploadId=aborted)
    boto_fails(
        "NoSuchUpload", 404, S3.list_parts, Bucket=B_BOTO, Key="obj/aborted", UploadId=aborted
    )
    boto_fails("NoSuchKey", 404, S3.get_object, Bucket=B_BOTO, Key="obj/aborted")


@case("main", "boto3/range-get")
def _(tmp):
    data = blob("boto-range", 3 * MIB + 100)
    size = len(data)
    S3.put_object(Bucket=B_BOTO, Key="obj/range", Body=data)
    for spec, (first, last) in [
        ("bytes=0-0", (0, 0)),
        (f"bytes={MIB - 10}-{2 * MIB + 10}", (MIB - 10, 2 * MIB + 10)),
        (f"bytes={size - 7}-", (size - 7, size - 1)),
        ("bytes=-4096", (size - 4096, size - 1)),
        # A last byte past the end is cut to the end, not refused.
        (f"bytes={size - 3}-{size + 50}", (size - 3, size - 1)),
    ]:
        got = S3.get_object(Bucket=B_BOTO, Key="obj/range", Range=spec)
        equal(got["ResponseMetadata"]["HTTPStatusCode"], 206, f"{spec} status")
        equal(got["ContentRange"], f"bytes {first}-{last}/{size}", f"{spec} ContentRange")
        equal(sha(got["Body"].read()), sha(data[first : last + 1]), f"{spec} bytes")
    boto_fails(
        "InvalidRange", 416, S3.get_object, Bucket=B_BOTO, Key="obj/range", Range=f"bytes={size}-"
    )


@case("main", "boto3/conditional-get")
def _(tmp):
    data = blob("boto-conditional", 70_000)
    etag = S3.put_object(Bucket=B_BOTO, Key="obj/conditional", Body=data)["ETag"]
    target = {"Bucket": B_BOTO, "Key": "obj/conditional"}
    future = datetime.now(timezone.utc) + timedelta(days=1)
    past = datetime(2000, 1, 1, tzinfo=timezone.utc)

    def read(**condition):
        return sha(S3.get_object(**target, **condition)["Body"].read())

    equal(read(IfMatch=etag), sha(data), "If-Match on the current ETag")
    equal(read(IfNoneMatch='"0"'), sha(data), "If-None-Match on another")
    equal(read(IfModifiedSince=past), sha(data), "If-Modified-Since, past")
    boto_fails("304", 304, S3.get_object, **target, IfNoneMatch=etag)
    boto_fails("PreconditionFailed", 412, S3.get_object, **target, IfMatch='"0"')
    boto_fails("304", 304, S3.get_object, **target, IfModifiedSince=future)
    boto_fails("PreconditionFailed", 412, S3.get_object, **target, IfUnmodifiedSince=past)
    boto_fails("304", 304, S3.head_object, **target, IfNoneMatch=etag)
    boto_fails("412", 412, S3.head_object, **target, IfMatch='"0"')


@case("main", "boto3/read-through-another-gateway")
def _(tmp):
    data = blob("boto-cross", MIB + 99)
    S3.put_object(Bucket=B_BOTO, Key="obj/cross", Body=data)
    other = client(ENDPOINT_ALT)
    equal(sha(get_bytes(B_BOTO, "obj/cross", s3=other)), sha(data), "sha256 via the other gateway")
    other.delete_object(Bucket=B_BOTO, Key="obj/cross")
    boto_fails("NoSuchKey", 404, S3.get_object, Bucket=B_BOTO, Key="obj/cross")


@case("main", "boto3/bucket-delete")
def _(tmp):
    boto_fails("BucketNotEmpty", 409, S3.delete_bucket, Bucket=B_BOTO)
    keys = keys_under(B_BOTO)
    check(keys, "the bucket is already empty")
    for start in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[start : start + 1000]]
        S3.delete_objects(Bucket=B_BOTO, Delete={"Objects": batch, "Quiet": True})
    S3.delete_bucket(Bucket=B_BOTO)
    boto_fails("404", 404, S3.head_bucket, Bucket=B_BOTO)


# ---------------------------------------------------------------------------------------------
# main: the unsupported-operation denylist under percent-encoded names (#491)
# ---------------------------------------------------------------------------------------------

RAW_KEY = "guarded"
RAW_BODY = b"the bytes no denylisted request may replace or delete"

# (method, the query as SigV4 canonicalises it, the query as sent). Each names a subresource this
# gateway does not serve, with one character of the NAME percent-encoded, which is how #491 got
# past a denylist that compared raw names: the request fell through to the plain verb.
DENYLIST_VECTORS = [
    ("GET", "retention", "%72etention"),
    ("PUT", "tagging", "%74agging"),
    ("DELETE", "tagging", "%74agging"),
    ("GET", "acl", "ac%6C"),
    ("PUT", "acl", "ac%6c"),
    ("GET", "versionId=1", "version%49d=1"),
    ("DELETE", "versionId=1", "version%49d=1"),
    ("GET", "attributes", "%61ttributes"),
]
BUCKET_DENYLIST_VECTORS = [
    ("GET", "versioning", "%76ersioning"),
    ("GET", "acl", "%61cl"),
    ("PUT", "policy", "polic%79"),
    ("DELETE", "lifecycle", "lifec%79cle"),
    ("GET", "versions", "version%73"),
]


@case("main", "raw/encoded-subresource-names-answer-501")
def _(tmp):
    S3.create_bucket(Bucket=B_RAW)
    S3.put_object(Bucket=B_RAW, Key=RAW_KEY, Body=RAW_BODY)
    wrong = []
    vectors = [(f"/{B_RAW}/{RAW_KEY}", v) for v in DENYLIST_VECTORS]
    vectors += [(f"/{B_RAW}", v) for v in BUCKET_DENYLIST_VECTORS]
    for path, (method, signed, wire) in vectors:
        body = b"replacement" if method == "PUT" else b""
        status, text = signed_raw(method, f"{path}?{signed}", f"{path}?{wire}", body)
        if status != 501 or "<Code>NotImplemented</Code>" not in text:
            wrong.append(f"{method} {path}?{wire} -> {status} {text[:120]!r}")
    check(not wrong, "not refused 501 NotImplemented: " + "; ".join(wrong))
    equal(get_bytes(B_RAW, RAW_KEY), RAW_BODY, "the object after the refused requests")
    equal(keys_under(B_RAW), [RAW_KEY], "the bucket after the refused requests")


@case("main", "raw/encoded-part-number-is-not-a-plain-put")
def _(tmp):
    # #491's own vector: `partNumber` with one character encoded once overwrote the object as a
    # plain PUT. It names an upload part, so with no such upload it is refused as one.
    path = f"/{B_RAW}/{RAW_KEY}"
    status, text = signed_raw(
        "PUT",
        f"{path}?partNumber=1&uploadId=no-such-upload",
        f"{path}?part%4Eumber=1&uploadId=no-such-upload",
        b"replacement",
    )
    check(
        status == 404 and "<Code>NoSuchUpload</Code>" in text,
        f"want 404 NoSuchUpload, got {status} {text[:200]!r}",
    )
    # And with the encoded key alone, which is no operation's key set: refused as ill-formed.
    status, text = signed_raw(
        "PUT", f"{path}?partNumber=1", f"{path}?part%4Eumber=1", b"replacement"
    )
    check(
        status == 400 and "<Code>InvalidArgument</Code>" in text,
        f"want 400 InvalidArgument, got {status} {text[:200]!r}",
    )
    equal(get_bytes(B_RAW, RAW_KEY), RAW_BODY, "the object after the refused requests")


# ---------------------------------------------------------------------------------------------
# An object that cannot be rebuilt answers a structured 503 (#464)
# ---------------------------------------------------------------------------------------------


def durable_blob():
    return blob("durable", DURABLE_SIZE)


@case("main", "durable/write-before-the-fault")
def _(tmp):
    S3.create_bucket(Bucket=B_DURABLE)
    S3.put_object(Bucket=B_DURABLE, Key=DURABLE_KEY, Body=durable_blob())
    equal(sha(get_bytes(B_DURABLE, DURABLE_KEY)), sha(durable_blob()), "round trip sha256")


@case("degraded", "boto3/unrecoverable-get-answers-503")
def _(tmp):
    boto_fails("ServiceUnavailable", 503, S3.get_object, Bucket=B_DURABLE, Key=DURABLE_KEY)
    # The first byte of a range is as unrecoverable as the whole object.
    boto_fails(
        "ServiceUnavailable",
        503,
        S3.get_object,
        Bucket=B_DURABLE,
        Key=DURABLE_KEY,
        Range="bytes=0-99",
    )


@case("degraded", "awscli/unrecoverable-get-answers-503")
def _(tmp):
    out = tmp / "unrecoverable.out"
    aws_fails(
        "ServiceUnavailable",
        "s3api",
        "get-object",
        "--bucket",
        B_DURABLE,
        "--key",
        DURABLE_KEY,
        str(out),
    )
    # `aws s3 cp` reports a 503 in its transfer client's own words, with no S3 error code: the
    # pinned aws-cli says AWS_ERROR_S3_SLOW_DOWN. It fails for that reason, and leaves no file.
    done = aws("s3", "cp", f"s3://{B_DURABLE}/{DURABLE_KEY}", str(out), expect_ok=False)
    check(done.returncode != 0, "`aws s3 cp` of an unrecoverable object succeeded")
    check(
        "AWS_ERROR_S3_SLOW_DOWN" in done.stderr or "(ServiceUnavailable)" in done.stderr,
        f"`aws s3 cp` failed, but not on a 503: {done.stderr.strip()[-600:]}",
    )
    check(not out.exists(), "a failed download left a file behind")


@case("degraded", "boto3/metadata-still-answers")
def _(tmp):
    # The fault is in the data plane: what needs no chunk still answers.
    equal(
        S3.head_object(Bucket=B_DURABLE, Key=DURABLE_KEY)["ContentLength"],
        DURABLE_SIZE,
        "head_object ContentLength",
    )
    equal(keys_under(B_DURABLE), [DURABLE_KEY], "listing")


@case("recovered", "boto3/get-after-the-d-servers-return")
def _(tmp):
    got = until(
        180, "GET after the restart", lambda: get_bytes(B_DURABLE, DURABLE_KEY)
    )
    equal(sha(got), sha(durable_blob()), "sha256 after the restart")


@case("recovered", "awscli/get-after-the-d-servers-return")
def _(tmp):
    out = tmp / "recovered.out"
    aws("s3", "cp", f"s3://{B_DURABLE}/{DURABLE_KEY}", str(out))
    equal(sha_file(out), sha(durable_blob()), "sha256 after the restart")


@case("recovered", "boto3/write-after-the-d-servers-return")
def _(tmp):
    data = blob("after-restart", MIB + 1)
    until(
        180,
        "PUT after the restart",
        lambda: S3.put_object(Bucket=B_DURABLE, Key="after-restart", Body=data),
    )
    equal(sha(get_bytes(B_DURABLE, "after-restart")), sha(data), "round trip sha256")


# ---------------------------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------------------------


def wait_for_stack():
    """Block until both gateways answer and an object round-trips: the stack's gateways restart
    until FoundationDB is configured, and the D servers register with etcd after they start."""

    def probe():
        for endpoint in (ENDPOINT, ENDPOINT_ALT):
            s3 = client(endpoint)
            s3.list_buckets()
            try:
                s3.create_bucket(Bucket="conf-ready")
            except ClientError as e:
                if e.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
                    raise
            s3.put_object(Bucket="conf-ready", Key="probe", Body=b"ready")
            equal(get_bytes("conf-ready", "probe", s3=s3), b"ready", "probe bytes")

    until(300, "the stack is ready", probe)
    print("the stack answers on", ENDPOINT, "and", ENDPOINT_ALT)
    return 0


def run_phase(phase):
    failed = []
    for name, fn in CASES[phase]:
        started = time.monotonic()
        try:
            with tempfile.TemporaryDirectory(prefix="conf-") as tmp:
                fn(Path(tmp))
        except Exception as e:  # noqa: BLE001 - every failure is a failed case
            failed.append(name)
            message = str(e) if isinstance(e, AssertionError) else traceback.format_exc()
            print(f"FAIL {name} ({time.monotonic() - started:.1f}s): {message.strip()}")
        else:
            print(f"PASS {name} ({time.monotonic() - started:.1f}s)")
    total = len(CASES[phase])
    print(f"\nphase {phase}: {total - len(failed)} of {total} cases passed")
    for name in failed:
        print(f"  failed: {name}")
    return 1 if failed else 0


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("wait", *CASES):
        print(f"usage: matrix.py <wait|{'|'.join(CASES)}>", file=sys.stderr)
        return 2
    done = subprocess.run(["aws", "--version"], capture_output=True, text=True)
    print(f"clients: {done.stdout.strip()}; boto3 {boto3.__version__}")
    if sys.argv[1] == "wait":
        return wait_for_stack()
    return run_phase(sys.argv[1])


if __name__ == "__main__":
    sys.exit(main())
