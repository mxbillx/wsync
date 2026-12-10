FROM golang:1.27-alpine AS build
WORKDIR /src
# Контекст сборки — корень монорепо: общий go.mod и pkg/ рядом с сервисом.
COPY go.mod go.sum ./
RUN go mod download
COPY pkg ./pkg
COPY services/transcoder ./services/transcoder
RUN CGO_ENABLED=0 go build -o /out/transcoder ./services/transcoder/cmd/transcoder

FROM alpine:3.21
# ffmpeg нужен сервису: ffprobe (audio_security) и нарезка в HLS (audio_cutter).
RUN apk add --no-cache ca-certificates ffmpeg && adduser -D app
USER app
WORKDIR /app
COPY --from=build /out/transcoder .
ENTRYPOINT ["./transcoder"]
