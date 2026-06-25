FROM golang:1.22-alpine AS build
WORKDIR /src
COPY main.go .
RUN go build -o /broker main.go

FROM scratch
COPY --from=build /broker /broker
EXPOSE 8080
ENTRYPOINT ["/broker", "8080"]
