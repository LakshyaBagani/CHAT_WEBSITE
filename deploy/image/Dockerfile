# syntax=docker/dockerfile:1
# One Dockerfile for all services. Build argument SERVICE: the folder in
# services/. COMMAND: the folder in its cmd/, if it has another name. The build context is the root of the repository.
FROM golang:1.27.3-alpine AS build
ARG SERVICE
ARG COMMAND=${SERVICE}
# Without the workspace, which lists modules that are not copied here. The
# go.mod of each service names proto and shared with "replace".
ENV CGO_ENABLED=0 GOWORK=off GOFLAGS=-trimpath
WORKDIR /src
COPY deploy/image/ready.go /ready/main.go
RUN go build -ldflags="-s -w" -o /out/ready /ready/main.go
COPY proto proto
COPY shared shared
COPY services/${SERVICE} services/${SERVICE}
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd services/${SERVICE} && go build -ldflags="-s -w" -o /out/service ./cmd/${COMMAND}

# Chat keeps a copy of its rows there, if BK_INDEX_DIR says so.
RUN mkdir /out/index

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ready /out/service /
COPY --from=build --chown=nonroot:nonroot /out/index /index
USER nonroot
ENTRYPOINT ["/service"]
