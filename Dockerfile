FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y \
    build-essential \
    clang \
    cmake \
    pkg-config \
    protobuf-compiler \
    libprotobuf-dev \
    binutils \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY . /workspace

RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j4

CMD ["ctest", "--test-dir", "build", "--output-on-failure"]
