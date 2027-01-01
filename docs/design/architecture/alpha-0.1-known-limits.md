---
created: 01.01.2027 00:00
type: architecture
status: living
tags:
  - architecture
  - deployment
  - operations
  - release
---
# 0.1 Alpha — known limits

> **Read this before you size a test deployment.** 0.1 Alpha exists to be tested. These limits of
> the current implementation are known and will not be fixed before the tag. A failure that
> matches one of them is the limit, not a new defect: name the issue given here when you report
> it. Everything else is worth a report.
>
> The list is checked against the open issues when a candidate or the release is tagged
> ([#1340](https://github.com/getwyrd/wyrd/issues/1340)). Last checked: 2027-01-01, before
> `v0.1.0-rc.1`.

Deployment shapes, machine counts and bring-up are in the
[M4 first-deployment blueprint](m4-first-deployment-blueprint.md); what the release is and is not
is in its *honest scope statement*. This page is only the list of hard edges.

## Availability

- **One unreachable D server stops every write of object data.** A PUT or a part upload needs
  every one of its `n` fragment writes acknowledged. Restarting or losing one D server of a
  nine-server RS(6,3) fleet therefore fails them all until that server is back. What writes no
  fragment still works: a delete, and a PUT of an empty object. A gateway that is already
  running keeps serving reads, and repair still tolerates `m` lost fragments.
  ([#1331](https://github.com/getwyrd/wyrd/issues/1331))
- **A gateway does not start while a D server in its `--endpoints` list is unreachable.** It
  dials every endpoint at startup and exits if one dial fails, so a gateway restarted during
  such an outage serves nothing, reads included, though enough fragments survive. Do not
  restart a gateway while a D server is down. (Part of
  [#1331](https://github.com/getwyrd/wyrd/issues/1331)'s outage behaviour; it has no issue of
  its own yet.)

## Scale

- **About one million objects per deployment.** Past 2^20 (1,048,576) inode records the
  custodian's garbage collection, reconstruction, rebalance, backfill and post-restore passes
  fail on every run. Nothing is deleted wrongly, but lost fragments are no longer repaired and
  no space is reclaimed. ([#1337](https://github.com/getwyrd/wyrd/issues/1337))
- **How many fragments one D server can hold before it can no longer be listed is not
  measured.** Garbage collection lists every D server on every pass, and a pass that cannot list
  one reclaims nothing. The limit of about 175,000 fragments per server that earlier builds had
  is gone: a listing now travels in pieces. What remains is that each piece reads the names in
  the store's root directory again and must finish inside a fixed timeout, so a large enough or
  slow enough disk still cannot be listed. If garbage collection stops on a large store, report
  the fragment count and the disk type.
  ([#1364](https://github.com/getwyrd/wyrd/issues/1364))
- **Chunk size at most 16 MiB.** `wyrd s3 --chunk-size` accepts 1 MiB to 16 MiB and refuses
  to start with anything else. The chunk size also bounds an object: one PUT holds at most
  158 chunks, a multipart upload at most 80,896.
  ([#880](https://github.com/getwyrd/wyrd/issues/880))

## Deployment

- **The gateway's `--endpoints` list must name exactly `n` D servers, one per failure
  domain** (nine for RS(6,3)). Fragment `i` of every chunk goes to the `i`-th endpoint, and
  nothing checks the list. With fewer endpoints two fragments of a chunk land on one server, so
  losing that server costs both: the blueprint's six-server shapes accept exactly this, and
  tolerate the loss of one server, not three. Endpoints past the `n`-th are never written to by
  a PUT.
  ([#1330](https://github.com/getwyrd/wyrd/issues/1330))

## Multipart uploads

- **Without TLS on the whole path to the gateway, someone on that path can publish an upload with
  parts missing.** aws-cli v2 sends the request that finishes a multipart upload with its part
  list outside the signature (`UNSIGNED-PAYLOAD`), and the gateway serves it, as AWS S3 does. A
  party that can alter that request, or that reads it and sends it again with a list of its own
  while the signature is fresh, can leave parts out. It cannot add, swap, reorder or repeat them.
  The client is answered `200`, and only the object's ETag and length show the difference. Use
  TLS up to the gateway, or a client that signs this request's body, as boto3 does.
  ([#1464](https://github.com/getwyrd/wyrd/issues/1464))

## S3 listing

- **A listing page that takes more than 60 seconds answers `500`.** Two shapes of bucket can
  reach that on a slow metadata store, and a retry does the same. With a delimiter, each group
  of 32 or more keys costs two metadata calls, so very many such groups under one prefix add
  up: ask for a smaller `max-keys`. And a very long run of names with no published object is
  read and skipped whatever `max-keys` says: only a `prefix`
  or `start-after` beyond the run gets past it.
  ([#1426](https://github.com/getwyrd/wyrd/issues/1426))

## No longer limits

Two limits named when this list was first drawn up were fixed before the first candidate:

- Garbage collection stopping at about 175,000 fragments per D server
  ([#1327](https://github.com/getwyrd/wyrd/issues/1327)). What is left of it is the unmeasured
  limit under *Scale* above.
- Every ListObjects page reading the whole bucket, and a bucket past 2^20 keys not listing at
  all ([#1328](https://github.com/getwyrd/wyrd/issues/1328)). A page now reads what it needs,
  not the bucket. What is left of it is the 60-second limit under *S3 listing* above.

## For the release notes

Proposal 0018 puts a release's notes in its annotated tag. The section below is the text for the
tag message of a 0.1 Alpha candidate and of `v0.1.0`. Check each line against its issue when
tagging, drop a line whose issue has closed with no limit left, and change this page in the same
step.

```text
Known limits

0.1 Alpha is for testing. These limits are known and are not fixed in
this release. A failure that matches one is not a new defect: name the
issue when you report it.

- One unreachable D server stops every write of object data. A PUT or a
  part upload needs all n fragment writes acknowledged, so restarting or
  losing one D server of a nine-server RS(6,3) fleet fails them until it
  is back. Deletes still work, and a running gateway keeps serving
  reads. A gateway does not start while one of its D servers is
  unreachable, so do not restart one during such an outage. (#1331)
- About one million objects per deployment. Past 2^20 inode records the
  custodian's GC, reconstruction, rebalance, backfill and post-restore
  passes fail on every run. Nothing is deleted wrongly, but lost
  fragments are no longer repaired. (#1337)
- The gateway's --endpoints list must name exactly n D servers, one per
  failure domain. Fragment i goes to the i-th endpoint. Fewer endpoints
  put two fragments of a chunk on one server; more are never written to
  by a PUT. (#1330)
- Chunk size at most 16 MiB. (#880)
- How many fragments one D server can hold before garbage collection
  can no longer list it is not measured. The earlier limit of about
  175,000 fragments is gone. (#1364)
- Without TLS on the whole path to the gateway, someone on that path can
  finish an aws-cli multipart upload with parts left out, because that
  client does not sign the part list. Parts cannot be added, swapped,
  reordered or repeated. Use TLS up to the gateway. (#1464)
- A ListObjects page that takes more than 60 seconds answers 500. A
  delimiter over very many groups of 32 or more keys can reach that (a
  smaller max-keys gets through), and so can a long run of names with
  no published object (only a prefix or start-after beyond it does).
  (#1426)

The same list, with more detail:
https://getwyrd.dev/architecture/alpha-0.1-known-limits.html
```
