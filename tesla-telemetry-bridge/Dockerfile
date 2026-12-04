# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src

# Allow Go toolchain auto-upgrade if a newer patch version is required by go.mod
ENV GOTOOLCHAIN=auto

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/tesla-telemetry-bridge ./cmd/bridge

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/tesla-telemetry-bridge /tesla-telemetry-bridge

EXPOSE 4460

USER nonroot:nonroot

ENTRYPOINT ["/tesla-telemetry-bridge"]
