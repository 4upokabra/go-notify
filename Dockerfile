# syntax=docker/dockerfile:1
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN for cmd in notify producer webhook-sink; do \
      CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/$cmd ./cmd/$cmd; \
    done

# distroless: no shell, no package manager, runs as non-root
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /
# numeric uid: Kubernetes can only verify runAsNonRoot for a numeric user
USER 65532:65532
EXPOSE 8080 9090
ENTRYPOINT ["/notify"]
