# syntax=docker/dockerfile:1

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/noderun ./cmd/noderun \
    && mkdir -p /out/data

FROM alpine:3.21
RUN addgroup -g 65532 -S nonroot && adduser -u 65532 -S -G nonroot nonroot
COPY --from=build /out/noderun /usr/local/bin/noderun
COPY --from=build --chown=65532:65532 /out/data /home/nonroot/noderun
USER nonroot:nonroot
ENV APP_HOST=0.0.0.0 \
    NODERUN_DATA_DIR=/home/nonroot/noderun
EXPOSE 8080
ENTRYPOINT ["noderun"]
