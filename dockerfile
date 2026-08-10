FROM golang:1.24-alpine AS build

WORKDIR /src

# Copy the module files first so `go mod download` is cached independently of
# the source. Editing a .go file then costs a rebuild, not a re-download.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 go build -o /out/api ./cmd/api

# Runtime stage: only the binary ships, so the image stays ~15MB instead of the
# ~350MB it would be if we kept the Go toolchain around.
FROM alpine:3.20

RUN adduser -D -u 10001 app
USER app

COPY --from=build /out/api /usr/local/bin/api

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/api"]
