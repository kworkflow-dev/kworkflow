# CI passes a Go build cache as the build context gocache. Without one, the cache starts empty.
FROM scratch AS gocache

FROM --platform=$BUILDPLATFORM golang:1.27 AS build
# Fail if go.mod wants a newer toolchain than the image, instead of downloading one mid-build.
ENV GOTOOLCHAIN=local
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY cmd ./cmd
COPY internal ./internal
COPY deploy/crds ./deploy/crds
RUN --mount=type=cache,target=/root/.cache/go-build,from=gocache \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/kworkflow ./cmd/kworkflow

FROM gcr.io/distroless/static-debian12:nonroot
COPY LICENSE /LICENSE
COPY --from=build /out/kworkflow /kworkflow
ENTRYPOINT ["/kworkflow"]
