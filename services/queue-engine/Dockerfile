FROM golang:1.24-alpine AS builder
WORKDIR /workspace

# Copy priority-engine (needed by replace directive)
COPY services/priority-engine/go.mod services/priority-engine/go.sum ./services/priority-engine/
COPY services/priority-engine/ ./services/priority-engine/

# Copy queue-engine
COPY services/queue-engine/go.mod services/queue-engine/go.sum ./services/queue-engine/
RUN cd services/queue-engine && go mod download

COPY services/queue-engine/ ./services/queue-engine/

RUN CGO_ENABLED=0 GOOS=linux GOWORK=off \
    go build -C services/queue-engine -ldflags="-w -s" -o /bin/server ./cmd/server

FROM alpine:3.19
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /bin/server /bin/server
EXPOSE 8091
ENTRYPOINT ["/bin/server"]
