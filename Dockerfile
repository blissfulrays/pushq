# The web and Go stages run on the runner's own architecture and Go
# cross-compiles for the target, so a multi-arch build never runs npm or the
# Go compiler under QEMU emulation (which takes most of an hour for arm64).

# Build the dashboard (the output is plain JS/CSS, the same for every platform)
FROM --platform=$BUILDPLATFORM node:22-alpine AS web
WORKDIR /src/web
COPY web/package.json web/package-lock.json* ./
RUN npm install --no-audit --no-fund
COPY web/ ./
RUN npm run build

# Build the server (pure Go — no CGO)
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=web /src/web/build ./web/build
ARG TARGETOS TARGETARCH
ARG VERSION=dev
ARG COMMIT=none
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
    -ldflags "-s -w -X github.com/blissfulrays/pushq/internal/version.Version=${VERSION} -X github.com/blissfulrays/pushq/internal/version.Commit=${COMMIT}" \
    -o /pushq ./cmd/pushq

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /pushq /pushq
VOLUME ["/data"]
EXPOSE 8080
ENV PUSHQ_DB=sqlite:/data/pushq.db
ENTRYPOINT ["/pushq"]
CMD ["serve"]
# The image has no shell or curl, so the binary checks itself (GET /healthz).
# start-interval polls every second while starting, so a new container is
# marked healthy, and gets traffic from proxies that honour health (Traefik),
# about a second after it starts listening.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --start-interval=1s --retries=3 \
    CMD ["/pushq", "healthcheck"]
