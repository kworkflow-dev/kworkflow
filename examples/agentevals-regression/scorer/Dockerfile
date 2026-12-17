# Build from the repository root:
#   docker build -f examples/agentevals-regression/scorer/Dockerfile -t agentevals-scorer .
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ENV GOTOOLCHAIN=local
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY examples/agentevals-regression/scorer ./examples/agentevals-regression/scorer
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/scorer ./examples/agentevals-regression/scorer

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/scorer /scorer
ENTRYPOINT ["/scorer"]
