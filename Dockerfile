# Build stage
FROM golang:1.26-alpine AS builder

# Install git and ca-certificates
RUN apk add --no-cache git ca-certificates

# Set working directory
WORKDIR /build

# Copy go mod files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build binary
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o s3chan ./cmd/s3chan

# Final stage
FROM alpine:latest

# Install ca-certificates for HTTPS
RUN apk --no-cache add ca-certificates

# Create app user
RUN addgroup -g 1000 app && \
    adduser -D -u 1000 -G app app

# Set working directory
WORKDIR /app

# Copy binary from builder
COPY --from=builder /build/s3chan .

# Create data and backup directories
RUN mkdir -p /app/data /app/backup && \
    chown -R app:app /app

# Switch to app user
USER app

# Expose WebSocket port
EXPOSE 8080

# Run binary
CMD ["./s3chan"]