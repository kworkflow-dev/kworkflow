FROM golang:1.27-alpine@sha256:cf2fc05a29c7c40e7e14c6528ed5ca016d2b82daa1104c8004d9679589c7ed4d AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -o /gitserver .

FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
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
