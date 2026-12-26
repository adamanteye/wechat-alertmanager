FROM docker.io/library/rust:1.99.0-alpine3.24 AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN CARGO_PROFILE_RELEASE_STRIP=symbols cargo build --release --locked

FROM scratch
COPY --from=build /src/target/release/wechat-alertmanager /wechat-alertmanager
WORKDIR /etc/wechat-alertmanager
USER 65532:65532
EXPOSE 9095
ENTRYPOINT ["/wechat-alertmanager"]
