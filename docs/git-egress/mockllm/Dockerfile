FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
RUN CGO_ENABLED=0 GOBIN=/out go install github.com/kagent-dev/mockllm/cmd/mockllm@v0.1.0

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
COPY --from=build /out/mockllm /mockllm
ENTRYPOINT ["/mockllm"]
