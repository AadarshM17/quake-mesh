# Build a static quakectl, then copy only the binary and the committed
# extract into a distroless image that runs as a non-root user.
# GO_IMAGE lets CI build from a registry mirror of the same golang image.
ARG GO_IMAGE=golang:1.22-alpine
FROM ${GO_IMAGE} AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/quakectl ./cmd/quakectl

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/quakectl /usr/local/bin/quakectl
COPY testdata ./testdata
EXPOSE 7001
ENTRYPOINT ["quakectl"]
CMD ["serve", "-id", "n1", "-addr", ":7001"]
