FROM golang:1.26-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /mineraft ./cmd/mineraft \
 && CGO_ENABLED=0 go build -o /mineraft-cluster ./cmd/mineraft-cluster

FROM alpine:3

COPY --from=build /mineraft /mineraft
COPY --from=build /mineraft-cluster /mineraft-cluster

ENTRYPOINT ["/mineraft"]
