# ADR-004: On-demand computation (scorer as Lambda)

Status: Accepted (design phase). Related: [01-architecture](../01-architecture.md) §4, §5, §11; [06-serving](../06-serving.md).

## Context

The product shows a transparent, deterministic demo score per HCP row (a weighted heuristic, spec §2: no runtime model inference). The score depends on caller-supplied weights (preview), so it cannot be fully precomputed into the release. Two requirements pull apart: the release data must stay immutable and authoritative in PostgreSQL, and the spec requires one Lambda container build with a local RIE path and a real AWS Lambda path (A13). The scorer must not become a second source of truth.

## Decision

- Scoring is a **pure function** in `launchpad.scorer` (rows + weights + correlation id in, scores + reasons out). It has no database, object-store, clock or network access, no persistence and no side effects. Same input yields byte-identical output.
- It is packaged as a **Lambda container image** (`public.ecr.aws/lambda/python:3.12`, code kept 3.11-compatible) and invoked by the API through the `Scorer` port (`LambdaScorer`, boto3 `lambda.invoke`). Locally the RIE container serves the same handler on `/2015-03-31/functions/function/invocations` via `endpoint_url`.
- The API reads the rows from PostgreSQL (RLS, tenant scoped), sends only the needed fields to the scorer, and merges results into the response. Nothing the scorer returns is stored. Score preview is on in demo/test and **off by default in prod** (01 §4).
- The Lambda is private: no function URL, IAM invoke only by the `serving` role, not in a VPC, reserved concurrency cap, execution role with logs only.
- A weights hash and scorer version are returned with each response so a result can be reproduced.

## Alternatives considered

- **Compute in the API process**: simplest and fastest, but the spec requires the Lambda path and the isolation it demonstrates (no data access, least privilege). It would also tie scoring changes to API releases. Rejected.
- **Precompute scores in the pipeline and store them in the release**: makes scoring part of the immutable release and removes live weights; it contradicts preview semantics and would inflate the artifact contract. Rejected (a default-weights score column may still exist if [04](../04-normalize-model-reconcile.md) defines it; that is not this scorer).
- **Scorer reads the release from S3 itself**: gives it data and credentials access, breaks tenant isolation through RLS. Rejected.
- **Lambda function URL or API Gateway in front**: unnecessary public surface. Rejected.
- **Batch/Glue scoring**: wrong latency and cost profile. Rejected.

## Consequences

- Extra network hop and cold starts: measured separately (warm p95 <= 750 ms for 100 requests in RIE, cold reported separately, [07](../07-security-ops-performance.md)).
- Payload size limits (6 MB synchronous) are far above the preview cap of 100 validated feature rows per call (06 §3.6).
- The handler is unit-testable without AWS and also tested inside the image; both paths share the code, satisfying the spec's "same handler" rule.
- Failure of the Lambda degrades only score preview (503 `scorer_unavailable`); list and status reads keep working because published scores come from `serving_hcp_weekly`, not from the scorer.
- Python 3.12 runtime vs 3.11 elsewhere: scorer dependencies stay minimal and pure-Python to avoid drift; the Lambda image tests run on 3.12.
