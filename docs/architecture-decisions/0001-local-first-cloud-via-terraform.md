# ADR 0001: Local first, cloud through Terraform

- **Status:** accepted
- **Date:** 2026-12-06

## Context

Reviewers and hiring teams should be able to run the whole platform with one command and no cloud account. Benchmarks and the demo still need a realistic cloud deployment, and a personal project cannot afford services left running.

## Decision

- Everything runs locally under `docker compose`: Kafka in KRaft mode, PostgreSQL, Redis, an S3-compatible object store standing in for S3 (see ADR 0003), and an Iceberg REST catalog.
- Code uses open interfaces only (the Kafka protocol, the S3 API, the Iceberg REST catalog), so the same code runs on AWS: MSK or Kinesis, S3, and Glue or a REST catalog.
- AWS infrastructure lives in `infrastructure/terraform/`. It is applied for benchmarks and demo recordings, then destroyed.

## Consequences

- Anyone can clone and run the platform in minutes.
- Local numbers are labelled as local, and cloud benchmark numbers come from a recorded Terraform deployment.
- Managed-service features with no local equivalent are out of scope unless an ADR justifies them.
