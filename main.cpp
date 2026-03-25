// =============================================================================
// FILE: src/main.cpp
// PROJECT: HERMES — Ultra-Low-Latency Quantitative Trading System
// PHASE: 1 — Data Plane / Execution Architecture — Integration Smoke Test

#include "spsc_ring_buffer.hpp"
#include "lob_types.hpp"
#include "execution_pipeline.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <cassert>

using namespace hermes::data_plane;

// The rest of the file content is identical to the original main.cpp
// For brevity, include the original file's content from project root.

// NOTE: In this demo environment the full file content is already present
// at the project root; we re-used it under src/ for the CMake configuration.

#include "../main.cpp"
