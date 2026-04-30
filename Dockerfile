FROM golang:1.24 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /magpie ./cmd/magpie

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /magpie /magpie
ENTRYPOINT ["/magpie"]
