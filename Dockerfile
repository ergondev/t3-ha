FROM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build

WORKDIR /src
COPY go.mod ./
COPY pkg ./pkg
COPY cmd ./cmd

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/t3-ha-supervisor ./cmd/t3-ha-supervisor \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ws-relay ./cmd/ws-relay \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/t3-ha-snapshot ./cmd/t3-ha-snapshot

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=build /out/t3-ha-supervisor /usr/local/bin/t3-ha-supervisor
COPY --from=build /out/ws-relay /usr/local/bin/ws-relay
COPY --from=build /out/t3-ha-snapshot /usr/local/bin/t3-ha-snapshot

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/t3-ha-supervisor"]
