# =============================================================================
# CMakeLists.txt
# PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
# PHASE: 1 — Data Plane / Execution Architecture
#
# COMPILER REQUIREMENTS:
#   - Clang 20+ or GCC 15+ (C++26 support)
#   - std::experimental::simd (P1928) available in GCC 11+ / Clang 15+
#   - stdexec (P2300) fetched via FetchContent below
#
# BUILD MODES:
#   Release:   cmake -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=clang++-20 ..
#   Debug:     cmake -DCMAKE_BUILD_TYPE=Debug   -DCMAKE_CXX_COMPILER=clang++-20 ..
#   Sanitized: cmake -DHERMES_ASAN=ON -DHERMES_TSAN=ON ..
#   Benchmark: cmake -DHERMES_BENCH=ON ..
#
# PRODUCTION NOTES:
#   - Enable -march=native ONLY on the target co-location server.
#     Cross-compiling for a different micro-arch will silently generate wrong SIMD.
#   - LTO (-flto) is enabled in Release mode — reduces hot-path call overhead.
#   - PGO (Profile-Guided Optimization) hooks are included for Phase 5.
# =============================================================================

cmake_minimum_required(VERSION 3.30)

project(
    HERMES
    VERSION 0.1.0
    DESCRIPTION "Ultra-Low-Latency Quantitative Trading System — Data Plane"
    LANGUAGES CXX
)

# ─────────────────────────────────────────────────────────────────────────────
# C++26 Standard
# ─────────────────────────────────────────────────────────────────────────────
set(CMAKE_CXX_STANDARD 26)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)  # -std=c++26, NOT -std=gnu++26

# ─────────────────────────────────────────────────────────────────────────────
# Build Options
# ─────────────────────────────────────────────────────────────────────────────
option(HERMES_ASAN     "Enable AddressSanitizer"        OFF)
option(HERMES_TSAN     "Enable ThreadSanitizer"         OFF)
option(HERMES_UBSAN    "Enable UndefinedBehaviorSanitizer" ON)
option(HERMES_BENCH    "Build benchmarks (requires Google Benchmark)" OFF)
option(HERMES_DPDK     "Link against DPDK (requires dpdk-devel)"      OFF)
option(HERMES_RDMA     "Link against libibverbs/librdmacm"             OFF)

# ─────────────────────────────────────────────────────────────────────────────
# Compiler Detection and Flag Configuration
# ─────────────────────────────────────────────────────────────────────────────
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(STATUS "[HERMES] Compiler: Clang ${CMAKE_CXX_COMPILER_VERSION}")
    set(HERMES_SIMD_FLAGS "-mavx512f;-mavx512bw;-mavx512dq;-mavx512vl")
    set(HERMES_WARN_FLAGS
        "-Wall;-Wextra;-Wpedantic;-Wno-unused-parameter"
        "-Wthread-safety;-Wthread-safety-analysis"  # Clang thread annotations
        "-Wno-c++2c-extensions"                     # Allow C++26 extensions in Clang
    )
elseif(CMAKE_CXX_COMPILER_ID MATCHES "GNU")
    message(STATUS "[HERMES] Compiler: GCC ${CMAKE_CXX_COMPILER_VERSION}")
    set(HERMES_SIMD_FLAGS "-mavx512f;-mavx512bw;-mavx512dq;-mavx512vl")
    set(HERMES_WARN_FLAGS
        "-Wall;-Wextra;-Wpedantic;-Wno-unused-parameter"
        "-Wno-interference-size"   # std::hardware_destructive_interference_size warning
    )
else()
    message(WARNING "[HERMES] Unsupported compiler: ${CMAKE_CXX_COMPILER_ID}")
    set(HERMES_SIMD_FLAGS "")
    set(HERMES_WARN_FLAGS "-Wall;-Wextra")
endif()

# ─────────────────────────────────────────────────────────────────────────────
# Optimization Flags (by Build Type)
# ─────────────────────────────────────────────────────────────────────────────
set(HERMES_OPT_FLAGS_RELEASE
    "-O3"
    "-march=native"          # Enable all CPU features present on build machine.
                             # ONLY use on the target co-location server.
    "-ffast-math"            # Non-IEEE-754 math (OK: we use fixed-point, not doubles)
    "-funroll-loops"
    "-fomit-frame-pointer"
    "-flto=thin"             # ThinLTO: faster than full LTO, still effective
    "-fno-plt"               # Avoid PLT indirection for shared lib calls
    "-fvisibility=hidden"    # Reduce symbol export overhead
)

set(HERMES_OPT_FLAGS_DEBUG
    "-O0"
    "-g3"
    "-fno-omit-frame-pointer"
    "-fno-optimize-sibling-calls"
)

set(HERMES_OPT_FLAGS_RELWITHDEBINFO
    "-O2"
    "-g"
    "-march=native"
    "-fno-omit-frame-pointer"   # Keep frame pointers for perf/VTune profiling
)

# ─────────────────────────────────────────────────────────────────────────────
# Sanitizer Flags
# ─────────────────────────────────────────────────────────────────────────────
set(HERMES_SANITIZER_FLAGS "")

if(HERMES_ASAN AND HERMES_TSAN)
    message(FATAL_ERROR "ASAN and TSAN cannot be enabled simultaneously.")
endif()

if(HERMES_ASAN)
    list(APPEND HERMES_SANITIZER_FLAGS
        "-fsanitize=address"
        "-fsanitize-address-use-after-scope"
        "-fno-omit-frame-pointer"
    )
    message(STATUS "[HERMES] AddressSanitizer ENABLED")
endif()

if(HERMES_TSAN)
    list(APPEND HERMES_SANITIZER_FLAGS
        "-fsanitize=thread"
        "-fno-omit-frame-pointer"
    )
    message(STATUS "[HERMES] ThreadSanitizer ENABLED")
    # TSAN requires all libraries to be compiled with -fsanitize=thread.
    # This means stdexec must also be compiled with TSAN if enabled.
endif()

if(HERMES_UBSAN)
    list(APPEND HERMES_SANITIZER_FLAGS
        "-fsanitize=undefined"
        "-fsanitize=integer"
        "-fno-sanitize-recover=all"   # Treat UB as fatal (crash, don't continue)
    )
    message(STATUS "[HERMES] UndefinedBehaviorSanitizer ENABLED")
endif()

# ─────────────────────────────────────────────────────────────────────────────
# stdexec (P2300 Reference Implementation)
# https://github.com/NVIDIA/stdexec
#
# This is the C++26 std::execution reference implementation.
# In production: replace with your system's std::execution when available.
# ─────────────────────────────────────────────────────────────────────────────
include(FetchContent)

FetchContent_Declare(
    stdexec
    GIT_REPOSITORY https://github.com/NVIDIA/stdexec.git
    GIT_TAG        main  # Pin to a specific commit SHA in production.
    GIT_SHALLOW    TRUE
)

# stdexec is header-only — FetchContent just pulls the headers.
FetchContent_MakeAvailable(stdexec)

message(STATUS "[HERMES] stdexec (P2300) fetched and available")

# ─────────────────────────────────────────────────────────────────────────────
# HERMES Interface Library (shared compile options)
# ─────────────────────────────────────────────────────────────────────────────
add_library(hermes_options INTERFACE)

target_include_directories(hermes_options INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${stdexec_SOURCE_DIR}/include   # stdexec headers
)

target_compile_features(hermes_options INTERFACE cxx_std_26)

target_compile_options(hermes_options INTERFACE
    ${HERMES_WARN_FLAGS}
    ${HERMES_SIMD_FLAGS}
    ${HERMES_SANITIZER_FLAGS}

    # Hardware-specific optimizations (always on, regardless of build type).
    "-mfpmath=sse"              # Use SSE for scalar FP (not x87) — deterministic
    "-mno-vzeroupper"           # Suppress VZEROUPPER in hot loops (AVX-512 penalty)
    "-fno-exceptions"           # Exceptions are BANNED from hot-path code.
                                # This eliminates exception frame overhead from all
                                # functions in the hot path. Cold-path code (config
                                # loading, startup) may use exceptions via a facade.
    "-fno-rtti"                 # RTTI is banned. No dynamic_cast. No typeid.
                                # Use tagged unions or std::variant instead.

    # Linker flags that affect code generation.
    "-ffunction-sections"       # Place each function in its own ELF section.
    "-fdata-sections"           # Place each data object in its own ELF section.
                                # Combined with --gc-sections in linker, this
                                # eliminates dead code from the hot path binary.
)

# Apply build-type specific optimization flags.
target_compile_options(hermes_options INTERFACE
    $<$<CONFIG:Release>:${HERMES_OPT_FLAGS_RELEASE}>
    $<$<CONFIG:Debug>:${HERMES_OPT_FLAGS_DEBUG}>
    $<$<CONFIG:RelWithDebInfo>:${HERMES_OPT_FLAGS_RELWITHDEBINFO}>
)

# Linker options.
target_link_options(hermes_options INTERFACE
    ${HERMES_SANITIZER_FLAGS}
    $<$<CONFIG:Release>:-Wl,--gc-sections>    # Remove dead code sections.
    $<$<CONFIG:Release>:-Wl,-O2>              # Linker optimization pass.
)

# ─────────────────────────────────────────────────────────────────────────────
# Optional: DPDK Linkage
# ─────────────────────────────────────────────────────────────────────────────
if(HERMES_DPDK)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(DPDK REQUIRED libdpdk)
    target_compile_options(hermes_options INTERFACE ${DPDK_CFLAGS_OTHER})
    target_include_directories(hermes_options INTERFACE ${DPDK_INCLUDE_DIRS})
    target_link_libraries(hermes_options INTERFACE ${DPDK_LIBRARIES})
    target_compile_definitions(hermes_options INTERFACE HERMES_DPDK_ENABLED)
    message(STATUS "[HERMES] DPDK: ENABLED (${DPDK_VERSION})")
else()
    message(STATUS "[HERMES] DPDK: DISABLED (simulation mode)")
endif()

# ─────────────────────────────────────────────────────────────────────────────
# Optional: RDMA Linkage
# ─────────────────────────────────────────────────────────────────────────────
if(HERMES_RDMA)
    find_library(IBVERBS_LIB ibverbs REQUIRED)
    find_library(RDMACM_LIB rdmacm REQUIRED)
    target_link_libraries(hermes_options INTERFACE ${IBVERBS_LIB} ${RDMACM_LIB})
    target_compile_definitions(hermes_options INTERFACE HERMES_RDMA_ENABLED)
    message(STATUS "[HERMES] RDMA: ENABLED")
else()
    message(STATUS "[HERMES] RDMA: DISABLED (simulation mode)")
endif()

# ─────────────────────────────────────────────────────────────────────────────
# Main Executable: hermes_phase1
# ─────────────────────────────────────────────────────────────────────────────
add_executable(hermes_phase1
    src/main.cpp
)

target_link_libraries(hermes_phase1 PRIVATE
    hermes_options
    stdexec           # P2300 stdexec interface library
    pthread           # POSIX threads (std::thread backend)
    atomic            # Explicit linkage for libatomic on some systems
)

# Set binary output directory.
set_target_properties(hermes_phase1 PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)

# ─────────────────────────────────────────────────────────────────────────────
# Optional: Benchmarks (Google Benchmark)
# ─────────────────────────────────────────────────────────────────────────────
if(HERMES_BENCH)
    find_package(benchmark REQUIRED)

    add_executable(hermes_bench
        bench/spsc_bench.cpp      # SPSC ring throughput benchmark (Phase 1)
        bench/lob_bench.cpp       # LOB update throughput benchmark (Phase 1)
        bench/pipeline_bench.cpp  # End-to-end pipeline benchmark (Phase 1)
    )

    target_link_libraries(hermes_bench PRIVATE
        hermes_options
        stdexec
        benchmark::benchmark
        benchmark::benchmark_main
        pthread
        atomic
    )

    message(STATUS "[HERMES] Benchmarks: ENABLED")
endif()

# ─────────────────────────────────────────────────────────────────────────────
# CTest Integration
# ─────────────────────────────────────────────────────────────────────────────
enable_testing()

add_test(
    NAME hermes_phase1_smoke
    COMMAND hermes_phase1 100000     # Run smoke test with 100k ticks
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
)

set_tests_properties(hermes_phase1_smoke PROPERTIES
    TIMEOUT 30                       # Fail if it takes > 30 seconds
    PASS_REGULAR_EXPRESSION "Phase 1 Smoke Test: PASSED"
)

# ─────────────────────────────────────────────────────────────────────────────
# Install Rules (for co-location server deployment)
# ─────────────────────────────────────────────────────────────────────────────
install(
    TARGETS hermes_phase1
    RUNTIME DESTINATION bin
    COMPONENT runtime
)

install(
    DIRECTORY include/
    DESTINATION include/hermes
    COMPONENT development
    FILES_MATCHING PATTERN "*.hpp"
)

install(
    FILES CLAUDE.md
    DESTINATION share/hermes
    COMPONENT documentation
)

# ─────────────────────────────────────────────────────────────────────────────
# Build Summary
# ─────────────────────────────────────────────────────────────────────────────
message(STATUS "")
message(STATUS "╔══════════════════════════════════════════╗")
message(STATUS "║  HERMES Build Configuration Summary      ║")
message(STATUS "╠══════════════════════════════════════════╣")
message(STATUS "║  C++ Standard:  C++26                    ║")
message(STATUS "║  Build Type:    ${CMAKE_BUILD_TYPE}")
message(STATUS "║  Compiler:      ${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
message(STATUS "║  SIMD:          AVX-512 (F/BW/DQ/VL)    ║")
message(STATUS "║  DPDK:          ${HERMES_DPDK}                          ║")
message(STATUS "║  RDMA:          ${HERMES_RDMA}                          ║")
message(STATUS "║  ASAN:          ${HERMES_ASAN}                          ║")
message(STATUS "║  TSAN:          ${HERMES_TSAN}                          ║")
message(STATUS "║  UBSAN:         ${HERMES_UBSAN}                          ║")
message(STATUS "║  Benchmarks:    ${HERMES_BENCH}                          ║")
message(STATUS "╚══════════════════════════════════════════╝")
message(STATUS "")
message(STATUS "  Quick start:")
message(STATUS "    mkdir build && cd build")
message(STATUS "    cmake -DCMAKE_BUILD_TYPE=Release ..")
message(STATUS "    make -j$(nproc)")
message(STATUS "    ./bin/hermes_phase1 100000")
message(STATUS "")
