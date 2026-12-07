# syntax=docker/dockerfile:1

# ---- build ----
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
RUN apt-get update && apt-get install -y --no-install-recommends --only-upgrade ca-certificates && \
    rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.su[m] ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_DATE=unknown
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath \
    -ldflags "-s -w -X github.com/rknightion/cardiscope/internal/version.Version=${VERSION} -X github.com/rknightion/cardiscope/internal/version.Commit=${COMMIT} -X github.com/rknightion/cardiscope/internal/version.Date=${BUILD_DATE}" \
    -o /out/cardiscope ./cmd/cardiscope && \
    mkdir -m 0700 /out/data

# ---- runtime ----
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/cardiscope /usr/local/bin/cardiscope
COPY --from=build --chown=65532:65532 /out/data /var/lib/cardiscope
COPY --from=build /src/LICENSE /licenses/LICENSE
COPY --from=build /src/internal/web/assets/vendor/uPlot.LICENSE /licenses/uPlot.LICENSE
COPY --from=build /src/internal/web/assets/fonts/HankenGrotesk.OFL.txt /licenses/HankenGrotesk.OFL.txt
COPY --from=build /src/internal/web/assets/fonts/JetBrainsMono.OFL.txt /licenses/JetBrainsMono.OFL.txt
LABEL org.opencontainers.image.licenses="Apache-2.0 AND MIT AND OFL-1.1"
USER 65532:65532
EXPOSE 8080
# At the default 1,000,000-series cap (-max-series), run in a 2 GiB container
# with 4 vCPU and set GOMEMLIMIT=1600MiB so the Go runtime stays within the
# container memory budget under sustained remote-write bursts. For a smaller
# cap, size the container at about 2 GiB * max_series / 1,000,000 (512 MiB at
# least) with GOMEMLIMIT at 78% of it: -max-series=250000 fits 512 MiB with
# GOMEMLIMIT=400MiB. Startup logs a WARN when GOMEMLIMIT is below 1600 MiB per
# 1,000,000 series.
#
# Binding 0.0.0.0:8080 fails closed unless authentication is configured via
# CARDISCOPE_AUTH_TOKEN (>= 32 bytes, e.g. -e CARDISCOPE_AUTH_TOKEN=...) or
# -auth-token-file (pair with -cookie-secure behind an external TLS proxy), or
# -allow-unauthenticated (CARDISCOPE_ALLOW_UNAUTHENTICATED=true) is explicitly
# enabled for trusted local or private-network testing.
#
# For native TLS, mount the PEM certificate chain and unencrypted private key
# readable by nonroot user 65532:65532 (for example mode 0440 or 0400) and pass
# -tls-cert /path/to/tls.crt -tls-key /path/to/tls.key. Native TLS sets Secure
# login cookies automatically, reloads rotated PEM files every 60s, and serves
# /healthz and /readyz over HTTPS on -listen.
ENTRYPOINT ["/usr/local/bin/cardiscope"]
CMD ["-listen", "0.0.0.0:8080"]
