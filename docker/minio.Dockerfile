# Community MinIO binaries are no longer published as images on Docker Hub; the pinned
# Chainguard builds of the newest community release supply the binaries (distroless, so no
# shell for healthchecks or init scripts). They are copied onto the pinned Python base.
FROM cgr.dev/chainguard/minio@sha256:33c0bd052ced5ed23feb802e08c43dc241129ceeccec4182be87fdfb7cccfcf7 AS minio-bin
FROM cgr.dev/chainguard/minio-client@sha256:9abedf61361866087ac894c4b763498cbcaca1222f76a30f4abad500826d95cd AS mc-bin
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS base

FROM base AS server
COPY --from=minio-bin /usr/bin/minio /usr/bin/minio
RUN mkdir /data && chown 65532:65532 /data
USER 65532
ENTRYPOINT ["minio"]

FROM base AS init
COPY --from=mc-bin /usr/bin/mc /usr/bin/mc
