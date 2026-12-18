FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
RUN CGO_ENABLED=0 GOBIN=/out go install github.com/kagent-dev/mockllm/cmd/mockllm@v0.1.0

FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
COPY --from=build /out/mockllm /mockllm
ENTRYPOINT ["/mockllm"]
