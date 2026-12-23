# syntax=docker/dockerfile:1.7
# MinIO withdrew its public container images and release binaries in 2026.
# This builds the same server and client releases from their tagged sources.
FROM golang:1.22-bookworm AS builder

ARG MINIO_RELEASE=2024-06-13T22-53-53Z
ARG MINIO_COMMIT=20960b6a2ddb9594ee418035b3c7c7fe92ae6a12
ARG MC_RELEASE=2024-06-12T14-34-03Z
ARG MC_COMMIT=e7c9a733c680fe62066d24e8718f81938b4f6606

RUN set -eu; \
    build() { \
        name="$1"; release="$2"; commit="$3"; \
        version="${release%%T*}T$(echo "${release#*T}" | tr - :)"; \
        pkg="github.com/minio/${name}/cmd"; \
        git init -q "/src/${name}"; cd "/src/${name}"; \
        git remote add origin "https://github.com/minio/${name}.git"; \
        git fetch -q --depth 1 origin "${commit}"; \
        git checkout -q --detach FETCH_HEAD; \
        CGO_ENABLED=0 go build -tags kqueue -trimpath -o "/out/${name}" \
            -ldflags "-s -w -X ${pkg}.Version=${version} -X ${pkg}.ReleaseTag=RELEASE.${release} -X ${pkg}.CommitID=${commit} -X ${pkg}.ShortCommitID=$(echo "${commit}" | cut -c1-12)"; \
    }; \
    build minio "${MINIO_RELEASE}" "${MINIO_COMMIT}"; \
    build mc "${MC_RELEASE}" "${MC_COMMIT}"

FROM debian:bookworm-slim
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=builder /out/minio /out/mc /usr/local/bin/
EXPOSE 9000 9001
VOLUME ["/data"]
ENTRYPOINT ["minio"]
