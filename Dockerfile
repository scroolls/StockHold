FROM golang:1.26.11-alpine3.24 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY cmd ./cmd
COPY gen ./gen
COPY internal ./internal
RUN go build -mod=readonly -trimpath -ldflags="-s -w" -o /bin/stockhold ./cmd/stockhold \
    && go build -mod=readonly -trimpath -ldflags="-s -w" -o /bin/stockholdctl ./cmd/stockholdctl

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /bin/stockhold /stockhold
COPY --from=build /bin/stockholdctl /stockholdctl
USER 65532:65532
EXPOSE 9090
ENTRYPOINT ["/stockhold"]
