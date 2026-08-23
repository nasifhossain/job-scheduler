# Build context is the repo root (see docker-compose.yml), since the
# apiserver binary needs the full module to compile.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/apiserver ./cmd/apiserver

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/apiserver /usr/local/bin/apiserver
ENTRYPOINT ["/usr/local/bin/apiserver"]
