FROM golang:1.26-alpine AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags=-s -o /out/ ./cmd/dkv ./cmd/dkvctl && mkdir /out/data

FROM scratch
COPY --from=build /out/dkv /out/dkvctl /
# A named volume mounted here inherits this ownership.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532
ENTRYPOINT ["/dkv"]
