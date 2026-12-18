FROM golang:1.27-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /gitserver .

FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
COPY collect.sh /tmp/seed/collect.sh
RUN apk add --no-cache git git-daemon \
 && git init -q --bare -b main /srv/git/repo.git \
 && git -C /srv/git/repo.git config http.receivepack true \
 && git -C /tmp/seed init -q -b main \
 && git -C /tmp/seed add collect.sh \
 && git -C /tmp/seed -c user.name=seed -c user.email=seed@example.com commit -q -m seed \
 && git -C /tmp/seed push -q /srv/git/repo.git main \
 && rm -rf /tmp/seed
COPY --from=build /gitserver /gitserver
ENTRYPOINT ["/gitserver"]
