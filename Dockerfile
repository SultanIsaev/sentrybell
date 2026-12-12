FROM golang:1.27.4-alpine3.24 AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local

COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN go build -trimpath -tags timetzdata -ldflags '-s -w' -o /out/sentrybell ./cmd/sentrybell

FROM alpine:3.24
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/sentrybell /usr/local/bin/sentrybell
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/sentrybell"]
