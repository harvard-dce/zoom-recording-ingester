# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [unreleased]

### Security

- Security update (2026-12-07). Upgrades for the deployed Lambda
  dependencies (`functions/requirements.txt`): pyjwt 2.12.1 → 2.15.1,
  cryptography 48.0.0 → 51.0.1, pyasn1 0.6.3 → 0.6.5, urllib3 2.7.0 → 2.8.0,
  httplib2 0.31.2 → 0.32.1, certifi 2026.5.20 → 2026.11.20.
- Dev/CLI tools: awscli 1.45.11 → 1.46.3, black 26.5.1 → 26.12.0,
  virtualenv 21.3.3 → 21.16.0 (with packaging, distlib, python-discovery).
- Not upgraded (major versions): oauthlib 3 → 4 (its CVEs are in server-side
  flows ZIP doesn't use) and filelock 3 → 4 (dev only).

### Fixed

- Every outbound HTTP request now has a timeout, so a stalled Zoom, Slack,
  webhook or Opencast endpoint can't hang a Lambda until it is killed:
  - Slack and on-demand (30s Lambdas): `utils.API_REQUEST_TIMEOUT`
    (3s connect / 5s per read). `zoom_api_request` also retries read
    timeouts, within a 16s retry budget, and makes a new Zoom JWT for
    every attempt.
  - Downloader and uploader (900s Lambdas): `utils.REQUESTS_TIMEOUT`
    (10s / 60s), now also the default in `oc_api_request`. The Opencast
    `addMediaPackage` ingest overrides it with a read timeout of up to
    780s (Opencast fetches the tracks before it responds), capped by the
    time left in the invocation minus 30s for error handling. With under
    60s of read time left, the uploader doesn't start the ingest and the
    message is retried.
- The downloader closes and drops its cached Zoom download response after
  a failed or invalid transfer, so a retry starts a new download instead
  of reusing the failed one.

## [4.5.1 - 2026-09-02]

### Fixed

- ZIP-104 Fix garbled CloudWatch log events: replace the unmaintained
  `aws-lambda-logging` package with an in-repo JSON formatter that
  newline-terminates every record (the missing terminator was the root
  cause of records concatenating into single giant events), reuse the
  Lambda runtime's log handler instead of replacing it, and correct
  `DEBUG` env flag parsing so `DEBUG=0` no longer enables debug logging

## [4.5.0 - 2026-05-26]

### Changed

- Upgrade all dependencies

## [4.4.0 - 2025-07-15]

### Changed

- ZIP-100 Fix decimal to int conversion error
- ZIP-101 Block on-demand ingests < minimum duration at the downloader phase
- ZIP-98 Do not ignore views that are not present in all segments anymore.
Segment holes will be filled by black video in Opencast.

## [4.3.0 - 2025-06-13]

### Changed

- Use python 3.12 and upgrade all dependencies
- Package function and dependencies as a docker image

## [4.2.5 - 2024-12-11]

### Changed

- uploader function now creates a new `requests.Session` object for each invocation
  to work around connection errors we see when re-using https connections

## [4.2.4 - 2024-08-02]

### Changed

- opencast-ecs deployment values now come from the database stack

## [4.2.3 - 2024-08-02]

### Added

- Support for ECS deployment

## [4.2.2 - 2024-08-02]

- added internal retry mechanism when downloading from zoom
- added `tcp_keepalive=True` to the boto3 s3 client

## [4.2.0 - 2023-10-10]

### Added

- new dynamodb table `RecordingEvents` to keep track of timestamps of events: recording
start, pause, resume, stop, which are passed to Opencast at ingest time.

## [4.1.0 - 2023-08-22]

### Changed

- Pass download token in Authorization Bearer header when getting the Zoom files

## [4.0.0 - 2023-08-09]

### Added

- new env var: `WEBHOOK_VALIDATION_SECRET_TOKEN`
- Webhook endpoint validation capability added to `zoom-webhook.py`

### Changed

- Upgrade CDK from v1.95.0 to v1.111.0 to get supported nodejs runtime needed by lambda
  function log retention
- reworked linting/formatting deps in pre-commit hook and github action
- Upgrade CDK from v1 to v2

### Removed

- references and usage of `OC_DB_PASSWORD` which was only needed by the opencast-op-counts
  function (which was removed in v3.4.0
- unneeded zoom API call to retrieve `host_name` (the zoom meeting host)

## [3.4.0 - 2023-05-31]

### Changed

- Removed opencast-op-counts function

## [3.3.0 - 2023-05-25 (not released)]

### Changed

- bump codebuild environment size from medium to large; increase build timeout to 30m
- bump max memory for schedule update function to 256 to address out of memory failures
- Dependency updates
- ZIP-74: ingest chat files to Opencast
- Check lambda function update status before publishing. Change to ubuntu-20.04.
- Fix two zoom api tests

## [3.2.0 - 2022-08-25]

### Changed

- ZIP-81: use the OC external api event endpoint to determine if mp id exists (OC 11.x)
- Update lint tool versions

## [3.1.1 - 2022-03-10]

### Changed

- updated flake8 and black versions
- Fixed bug where slack tool assumed `ingest_request_time` was always present

## [3.1.0] - 2022-01-13

### Added
- New optional parameters for on demand ingest (`/ingest` endpoint): `ingest_all_mp4` (boolean),
and `oc_workflow` (string).
- Added `ArchiveFileParamGenerator` to uploader lambda. When `ingest_all_mp4` is
true then the `ArchiveFileParamGenerator` generates file parameters for all files
using the view to flavor mapping:
```
{
        "active_speaker": "speaker/chunked+source",
        "shared_screen": "shared-screen/chunked+source",
        "gallery_view": "gallery/chunked+source",
        "shared_screen_with_gallery_view": "shared-screen-gallery/chunked+source",
        "shared_screen_with_speaker_view": "shared-screen-speaker/chunked+source",
}
```
- `BUFFER_MINUTES` env var for downloader function
- `stack.changeset` task for more cautious deploys

### Changed
- Changed env var OC_WORKFLOW to DEFAULT_OC_WORKFLOW.
- Removed unused env var OC_FLAVOR.
- Fixed bug where reason from previous status sometimes appeared.

## [3.0.1] - 2021-07-15

### Changed
- Fix error message indicating in which channel / DM the tool can be use to not
mention any channel if `SLACK_ZIP_CHANNEL` is not specified.

## [3.0.0] - 2021-07-07

### Added
- Slack tool for querying recording status from recording start to ingest
- New endpoint /slack for receiving notifications from the Slack tool
- New endpoint /status for querying status
- New dynamoDB table to store status data
- Linting (flake8 & black)
- Github action: automated lint and unit test checks

### Changed
- Change "Source" in Opencast from "Zoom Ingester Pipeline" to "ZIP-[uuid]"
- Dependency version updates
- Switch from using zak token to download token

## [2.4.7] - 2021-02-25

### Changed
- Increase dynamo write capacity from 1 to 3

## [2.4.6] - 2021-02-12

### Changed
- Increase uploader max run time and message visibility to 900 seconds

## [2.4.5] - 2021-02-10

### Changed
- Upgrade cdk to 1.89.0

## [2.4.4] - 2021-02-10

### Changed
- Upgrade httplib2 from 0.18.1 to 0.19.0
- Simplify handling of broken download links

## [2.4.3] - 2021-01-29

### Changed
- Increase uploader timeout from 300 to 600 seconds

## [2.4.2] - 2021-01-27

### Changed
- Remove "creator" from ingest metadata

## [2.4.1] - 2021-01-07

### Changed
- Require either Apigee credentials or Zoom API credentials but not both

## [2.4.0] - 2021-01-07

### Added
- Apigee support

## [2.3.1] - 2020-12-03

### Changed
- Ignore minimum duration check if on demand ingest

## [2.3.0] - 2020-11-19

### Changed
- Reworked schedule parsing, added title to schedule, interpret typenum based on title

## [2.2.3] - 2020-11-05

### Changed
- Include resource tags from `STACK_TAGS` in stack creation

## [2.2.2] - 2020-10-28

### Changed
- Fixed eleted files race condition
- Fixed google API service account credentials save function

## [2.2.1] - 2020-10-22

### Added
- Descriptive logging for schedule updates

## [2.2.0] - 2020-10-22

### Added
- "schedule_update" endpoint that, when triggered, updates the ZIP schedule from a pre-configured sheet from a Google Sheets document

## [2.1.0] - 2020-09-03

### Changed
- Filter false starts based on ffprobe duration data
- Handle case when all views not present in first segment
- Handle multi-day values like "MW", etc
- Change Saturday and Sunday codes to S and U
- Updates to schedule parser

## [2.0.0] - 2020-07-17

### Added
- CDK
- "allow_multiple_ingests" demand ingest endpoint query param
- `opencast-op-counts` function to check current number of running workflows in Opencast from the uploader lambda

### Removed
- `tasks.py` scripts that were made redundant by CDK

# [1.13.3]
# [1.13.2]
# [1.13.1]
# [1.13.0]
# [1.12.2]
# [1.12.1]
# [1.12.0]
# [1.11.6]
# [1.11.5]
# [1.11.4]
# [1.11.3]
# [1.11.2]
# [1.11.1]
# [1.11.0]
# [1.10.1]
# [1.10.0]
# [1.09.1]
# [1.09.0]
# [1.08.7]
# [1.08.6]
# [1.08.5]
# [1.08.4]
# [1.08.3]
# [1.08.2]
# [1.08.1]
# [1.08.0]
# [1.06.0]
# [1.05.0]
# [1.04.1]
# [1.04.0]
# [1.03.1]
# [1.03.0]
# [1.02.0]
# [1.01.0]
# [1.00.2]
# [1.00.1]
# [1.00.0]
