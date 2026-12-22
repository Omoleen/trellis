# syntax=docker/dockerfile:1
# One image serves every binary; the container's command picks api, worker,
# migrate or seed (BASE §10.5). Pin both base images by digest for production.
FROM golang:1.27.5 AS build
# The app's directory inside the build context: "." for an app's own
# repository; examples/shop when built from the platform's (its go.mod
# replaces the platform with ../..).
ARG APP_DIR=.
WORKDIR /src
COPY . .
WORKDIR /src/${APP_DIR}
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/api"]
