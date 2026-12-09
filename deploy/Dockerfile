FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/transcoder ./cmd/transcoder

FROM alpine:3.21
RUN apk add --no-cache ca-certificates && adduser -D app
USER app
WORKDIR /app
COPY --from=build /out/transcoder .
COPY migrations ./migrations
ENTRYPOINT ["./transcoder"]
