# Build context is the repo root (see docker-compose.yml), since the
# generator binary needs the full module to compile.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/generator ./cmd/generator

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/generator /usr/local/bin/generator
ENTRYPOINT ["/usr/local/bin/generator"]
