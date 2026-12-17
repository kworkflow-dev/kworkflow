FROM golang:1.27-alpine@sha256:cf2fc05a29c7c40e7e14c6528ed5ca016d2b82daa1104c8004d9679589c7ed4d AS build
RUN CGO_ENABLED=0 GOBIN=/out go install github.com/kagent-dev/mockllm/cmd/mockllm@v0.1.0

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
COPY --from=build /out/mockllm /mockllm
ENTRYPOINT ["/mockllm"]
