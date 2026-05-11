FROM golang:1.22-alpine AS builder
WORKDIR /app

# Need protoc tools? No — generated code is already in gen/
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOWORK=off go build -ldflags="-w -s" -o /bin/server ./cmd/server

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /bin/server /bin/server
EXPOSE 8083 9083
ENTRYPOINT ["/bin/server"]
