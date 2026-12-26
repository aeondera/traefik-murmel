# Builds the murmel server. The plugin is not built: Traefik loads it as
# source from this repository and interprets it.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY server/go.mod ./
RUN go mod download
COPY server/ ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /murmel-server .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /murmel-server /murmel-server
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/murmel-server"]
