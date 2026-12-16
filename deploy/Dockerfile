FROM --platform=$BUILDPLATFORM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH VERSION=dev
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/broker ./cmd/broker \
    && mkdir -p /out/data

FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/broker /usr/local/bin/broker
COPY --from=build --chown=nonroot:nonroot /out/data /var/lib/broker
ENV BROKER_DATA_DIR=/var/lib/broker \
    BROKER_BIND=:7001 \
    BROKER_RAFT_BIND=:7101
VOLUME /var/lib/broker
EXPOSE 7001 7101
STOPSIGNAL SIGTERM
HEALTHCHECK --interval=5s --timeout=4s --start-period=15s CMD ["/usr/local/bin/broker", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/broker"]
CMD ["serve"]
