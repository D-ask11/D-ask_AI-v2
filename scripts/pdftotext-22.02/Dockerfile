# pdftotext 22.02.0 only — the version P0CompatibleParser asserts (P0_PDFTOTEXT_VERSION).
# Not an application image: the app stays host-native (ADR-006). See README.md.
FROM ubuntu:22.04@sha256:b000e69a50ff940390233025e7a337fb8469b509e2334fa4d018ac30f3e18cdb
RUN apt-get update \
 && apt-get install -y --no-install-recommends poppler-utils=22.02.0-2ubuntu0.15 \
 && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["pdftotext"]
