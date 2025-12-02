# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /app

# Copy go mod files
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build producer
RUN CGO_ENABLED=0 GOOS=linux go build -o /producer ./cmd/producer

# Build consumer
RUN CGO_ENABLED=0 GOOS=linux go build -o /consumer ./cmd/consumer

# Producer image
FROM alpine:3.19 AS producer
RUN apk --no-cache add ca-certificates
COPY --from=builder /producer /producer
CMD ["/producer"]

# Consumer image
FROM alpine:3.19 AS consumer
RUN apk --no-cache add ca-certificates
COPY --from=builder /consumer /consumer
CMD ["/consumer"]

