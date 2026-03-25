# Docker Setup for Hermes Phase 1

Your project is now containerized for Linux x86_64 (supporting AVX-512). However, compilation currently fails due to C++26 SIMD incompatibilities.

## Build & Run

```bash
docker build --platform linux/amd64 -t hermes:phase1 .
docker run --rm --platform linux/amd64 hermes:phase1
```

## Current Status

**Issue**: C++26 compilation fails with GCC 14.2.0 in Ubuntu 24.04.  
**Cause**: Your source uses `std::experimental::parallelism_v2::simd` APIs that don't match GCC 14's implementation.

### Errors to Fix

1. **`lob_types.hpp:262`** - `stdx::reduce()` expects scalar arguments, not SIMD objects
   ```cpp
   // Problem: reduce() signature incompatibility with std::plus<int64_t>
   return stdx::reduce(quantities, std::plus<int64_t>{});
   ```

2. **`lob_types.hpp:274, 282`** - `stdx::minimum()` doesn't exist in your namespace
   ```cpp
   // These functions don't match the SIMD API in GCC 14
   ```

3. **Header redefinitions** - Some headers are missing `#pragma once` or include guards, causing multiple definition errors in C++26 compilation

### How to Fix

**Option A: Fix SIMD usage (C++26)**
- Review `/workspace/include/lob_types.hpp` and replace SIMD reductions with scalar operations
- Ensure all header files have `#pragma once` at the top

**Option B: Stick with C++23**
- Change `CMakeLists.txt` line 36: `set(CMAKE_CXX_STANDARD 23)` instead of `26`
- Most SIMD issues disappear with C++23

**Option C: Use newer Ubuntu/GCC**
- The Docker image uses Ubuntu 24.04 with GCC 14.2
- Try Ubuntu 25.04 (if released) or compile GCC 15+ from source

### Next Steps

1. **Fix your C++ code** - Add `#pragma once` to all headers
2. **Test locally with C++23** - Change CMakeLists.txt and verify compilation
3. **Rebuild Docker image** - Run: `docker build --platform linux/amd64 -t hermes:phase1 .`
4. **Verify with** - `docker run --rm --platform linux/amd64 hermes:phase1`

### Why Docker?

Running in Docker solves your AVX-512 flag issue:
- **macOS ARM64** → can't compile with `-mavx512f` (non-existent on ARM)
- **Docker x86_64 emulation** → Linux x86_64 environment understands AVX-512 flags perfectly
- **Reproducibility** → builds identically on any machine with Docker

### Debug the Build

To see compilation errors:
```bash
docker build --platform linux/amd64 -t hermes:phase1 . 2>&1 | grep "error:"
```

To run bash in the container and build manually:
```bash
docker run -it --platform linux/amd64 \
  -v $(pwd):/workspace \
  ubuntu:24.04 /bin/bash
# Then inside: apt update, install cmake/gcc-14, cd /workspace, cmake && make
```
