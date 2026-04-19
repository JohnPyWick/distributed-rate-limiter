FROM golang:1.24.3 AS builder

ARG APP
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/app ./cmd/${APP}

FROM gcr.io/distroless/base-debian12

COPY --from=builder /out/app /app
ENTRYPOINT ["/app"]
