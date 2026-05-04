FROM node:20-alpine AS ui
WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui/ ./
RUN npm run build

FROM golang:1.24 AS build
WORKDIR /src
COPY . .
COPY --from=ui /ui/dist ./ui/dist
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /magpie ./cmd/magpie

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /magpie /magpie
ENTRYPOINT ["/magpie"]
