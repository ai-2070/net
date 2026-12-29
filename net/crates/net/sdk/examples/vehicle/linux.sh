#!/bin/sh
# Run the car on Linux, in Docker, with this script's arguments. For example:
#
#   sdk/examples/vehicle/linux.sh --car g90 --cables --loss 0.5 --mbit 100 --cpu 25 --fault all
#
# What it builds stays in Docker volumes, so the next run starts sooner.
set -eu
crate=$(cd "$(dirname "$0")/../../.." && pwd)
repository=$(cd "$crate/../../.." && pwd)

docker build --quiet --tag net-vehicle - >/dev/null <<END
FROM ${RUST_IMAGE:-rust:bookworm}
RUN apt-get update && apt-get install -y iproute2 faketime
END

docker run --rm \
    -v "$repository":/src:ro -w /src/net/crates/net \
    -v net-vehicle-target:/target -e CARGO_TARGET_DIR=/target \
    -v net-vehicle-cargo:/usr/local/cargo/registry \
    -v net-vehicle-rustup:/rustup -e RUSTUP_HOME=/rustup \
    net-vehicle \
    cargo build --quiet --locked --profile "${PROFILE:-release}" \
    -p net-mesh-sdk --features net,cortex --example vehicle

# Making networks takes the first two, and mounting them the third. So does
# giving each node its share of a processor.
exec docker run --rm --init \
    --cap-add NET_ADMIN --cap-add SYS_ADMIN --security-opt apparmor=unconfined \
    -v net-vehicle-target:/target:ro ${VEHICLE_DATAGRAM:+-e VEHICLE_DATAGRAM} \
    net-vehicle "/target/${PROFILE:-release}/examples/vehicle" "$@"
