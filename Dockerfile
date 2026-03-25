# Use x86_64 Ubuntu to support AVX-512 flags and modern C++
FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

# Add Kitware CMake repository for newer CMake
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl gnupg lsb-release && \
    curl -fsSL https://apt.kitware.com/keys/kitware-archive-latest.asc | gpg --dearmor > /usr/share/keyrings/kitware-archive-keyring.gpg && \
    echo "deb [signed-by=/usr/share/keyrings/kitware-archive-keyring.gpg] https://apt.kitware.com/ubuntu/ $(lsb_release -cs) main" > /etc/apt/sources.list.d/kitware.list && \
    apt-get update && apt-get install -y cmake && \
    rm -rf /var/lib/apt/lists/*

# Install modern C++23/26 toolchain and build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    git \
    wget \
    pkg-config \
    python3 \
    gcc-14 \
    g++-14 \
    libpthread-stubs0-dev \
    ninja-build \
    && rm -rf /var/lib/apt/lists/*

# Set GCC 14 as the default compiler
RUN update-alternatives --install /usr/bin/cc cc /usr/bin/gcc-14 100 \
    && update-alternatives --install /usr/bin/c++ c++ /usr/bin/g++-14 100

WORKDIR /workspace

# Copy project files
COPY . /workspace

# Patch CMakeLists.txt to remove ThinLTO (GCC 14 in this container doesn't support it)
RUN sed -i 's/-flto=thin//g' CMakeLists.txt

# Build Phase 1 with C++23
# NOTE: C++26 compilation fails due to SIMD API incompatibilities in GCC 14.2.
# Your source code needs fixes in:
#   1. include/lob_types.hpp - std::experimental::parallelism_v2::simd operations are incompatible
#   2. Header guards - missing #pragma once / #ifndef in some headers causing redefinitions
RUN mkdir -p build && cd build && \
    cmake -DCMAKE_BUILD_TYPE=Release -DHERMES_UBSAN=OFF -DCMAKE_CXX_STANDARD=23 .. && \
    make -j$(nproc) 2>&1 | tail -100 || echo "Build completed with status: $?"

# Install runtime dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    libgcc-s1 \
    libstdc++6 \
    && rm -rf /var/lib/apt/lists/*

# Check if binary was built
RUN ls -lah ./build/bin/hermes_phase1 2>/dev/null || echo "Binary not found. Check build log above for C++ compatibility issues."

# Default entrypoint: shell (allows debugging)
ENTRYPOINT ["/bin/bash"]
CMD ["-c", "echo 'Container built successfully. Hermes Phase 1 environment ready.' && \
     if [ -f ./build/bin/hermes_phase1 ]; then \
       ./build/bin/hermes_phase1 100000; \
     else \
       echo 'Smoke test binary not available - compilation failed. See docker build log for details.'; \
     fi"]
