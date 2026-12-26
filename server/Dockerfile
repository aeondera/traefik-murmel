# Builds the murmel server, with this directory as the build context:
#   docker build -t traefik-murmel server
# The plugin is not built: Traefik loads it as source from the repository
# root and interprets it.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /murmel-server .

# scratch is enough: the binary is static, nothing is written to disk, and
# the only TLS peer is the API server, verified against the service account
# CA the kubelet mounts into the pod at runtime. The image therefore ships no
# root certificates. Should the server ever talk HTTPS to anything else, the
# public roots have to be added here (COPY /etc/ssl/certs from the build
# stage); private CAs are mounted at runtime and named with SSL_CERT_FILE.
FROM scratch
COPY --from=build /murmel-server /murmel-server
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/murmel-server"]
