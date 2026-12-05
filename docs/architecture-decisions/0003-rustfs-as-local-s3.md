# ADR 0003: RustFS as the local S3-compatible store

- **Status:** accepted
- **Date:** 2026-12-06
- **Supersedes:** the MinIO choice in the first version of the compose file

## Context

The local stack needs an S3-compatible object store for Iceberg data and metadata (ADR 0001). The first compose file used MinIO. The first real `docker compose up` failed because `minio/minio` and `minio/mc` can no longer be pulled anonymously from Docker Hub, and `quay.io/minio/minio` returned 401.

We tested two replacements on 2026-12-06:

| Option | Result |
| --- | --- |
| SeaweedFS 4.56 (`chrislusf/seaweedfs`) | Started, but its S3 gateway did not open its port: IAM loading failed for lack of an STS signing key. Binding to all interfaces crashed the server. Fixable, but it needed config this project should not have to carry. |
| RustFS 1.0.7 (`rustfs/rustfs`) | Worked first time with two environment variables: bucket create, upload and list through the AWS CLI. |

## Decision

- Use `rustfs/rustfs:1.0.7`, pinned, on port 9000 (S3 API) and 9001 (console).
- Create the bucket with the official `amazon/aws-cli` image, not a vendor CLI, so the init step works against any S3 implementation.
- Pin every image to an exact version where the registry offers one. An image disappearing should fail loudly in CI, not drift.

## Consequences

- RustFS is younger than MinIO. That is acceptable here: it is a local stand-in for S3, and the code only uses the standard S3 API through Iceberg's `S3FileIO`.
- The CI integration test (`tests/integration/test_stack.py`) proves on every push that the catalog can write table metadata to the store.
- Moving to another S3-compatible store, or to AWS S3, changes only the compose file and endpoint settings.
