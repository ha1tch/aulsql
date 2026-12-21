# aul server image.
#
# Notes:
#   - CGO is required by mattn/go-sqlite3, so the binary is linked against glibc
#     and must run on a Debian-based image (not alpine/scratch).
#   - JIT compilation is disabled by default in the runtime image: it shells out
#     to `go build -buildmode=plugin` and needs the Go toolchain plus the aul
#     source tree at runtime. Run `--jit=true` only on an image that keeps both.

FROM golang:1.22-bookworm AS build

# The official Go image already includes gcc and libc headers, so CGO (needed
# by mattn/go-sqlite3) works without an apt-get round trip.

WORKDIR /src

# Module proxy is overridable for networks where proxy.golang.org is slow:
#   docker build --build-arg GOPROXY=https://goproxy.cn,direct .
ARG GOPROXY=https://goproxy.cn,https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN cp VERSION pkg/version/version.txt \
 && CGO_ENABLED=1 \
    CGO_CFLAGS="-DSQLITE_ENABLE_MATH_FUNCTIONS" \
    CGO_LDFLAGS="-lm" \
    go build -trimpath -ldflags "-s -w" -o /out/aul ./cmd/aul

FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata curl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --create-home --home-dir /app aul \
 && mkdir -p /app/procedures /data \
 && chown -R aul:aul /app /data

COPY --from=build /out/aul /usr/local/bin/aul
COPY --chown=aul:aul procedures/ /app/procedures/

USER aul
WORKDIR /app

EXPOSE 8080 1433 5432 3306 50051
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8080/health || exit 1

ENTRYPOINT ["aul"]

# Override with `docker run ... aul <flags>` or Compose `command:`.
# NOTE: overriding CMD replaces the whole list, so restate every flag you need.
CMD ["--http-port", "8080", \
     "--tds-port", "1433", \
     "--proc-dir", "/app/procedures", \
     "--storage", "sqlite", \
     "--storage-path", "/data/aul.db", \
     "--jit=false", \
     "--log-format", "json"]
