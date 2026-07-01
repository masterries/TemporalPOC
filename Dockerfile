# syntax=docker/dockerfile:1

# Multi-stage build. The same image is used by all worker roles (fileshare,
# database, orchestrator, starter); the role is selected at runtime via --role.

FROM golang:1.24-bookworm AS build
WORKDIR /src

# Cache module downloads separately from the source.
COPY worker/go.mod worker/go.sum ./
RUN go mod download

COPY worker/ ./
# Static, stripped binary so it runs on a distroless base.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker .
# A state dir owned by the distroless nonroot user (uid 65532). A fresh named
# volume mounted at /state inherits this ownership, so the watcher can persist
# its sync state instead of only keeping it in memory.
RUN mkdir /state

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/worker /worker
COPY --from=build --chown=65532:65532 /state /state
ENTRYPOINT ["/worker"]
