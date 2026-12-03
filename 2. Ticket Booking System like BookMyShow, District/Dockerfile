FROM golang:1.25 AS build
WORKDIR /src
COPY go.mod go.sum* ./
COPY services ./services
ARG SERVICE
# go mod tidy writes go.sum if it's missing (no Go installed locally yet)
RUN go mod tidy && CGO_ENABLED=0 go build -o /app ./services/${SERVICE}

FROM gcr.io/distroless/static:nonroot
COPY --from=build /app /app
ENTRYPOINT ["/app"]
