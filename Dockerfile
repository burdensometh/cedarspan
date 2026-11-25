ARG RUST_IMAGE=rust:1.91.1-bookworm
ARG RUN_IMAGE=debian:bookworm-slim
FROM ${RUST_IMAGE} AS build
WORKDIR /work/cedarspan
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests
RUN cargo build --locked --offline --release

FROM ${RUN_IMAGE} AS runtime
RUN mkdir /data && chown 10001:10001 /data
COPY --from=build /work/cedarspan/target/release/cedarspan /usr/local/bin/cedarspan
USER 10001:10001
VOLUME /data
ENTRYPOINT ["cedarspan"]
CMD ["serve", "--dir", "/data", "--listen", "0.0.0.0:7460"]
