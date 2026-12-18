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
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/kworkflow ./cmd/kworkflow

FROM gcr.io/distroless/static-debian12:nonroot
COPY LICENSE /LICENSE
COPY --from=build /out/kworkflow /kworkflow
ENTRYPOINT ["/kworkflow"]
