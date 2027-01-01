cmake_minimum_required(VERSION 3.16)
project(nanorpc_lab VERSION 0.1.0 LANGUAGES CXX)

set(NANORPC_IS_TOP_LEVEL OFF)
if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(NANORPC_IS_TOP_LEVEL ON)
endif()

if(NANORPC_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
endif()

option(NANORPC_ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(NANORPC_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(NANORPC_BUILD_LABS "Build Stage 1 C++ object model and linking labs" ${NANORPC_IS_TOP_LEVEL})
option(NANORPC_BUILD_TESTS "Build unit and integration tests" ${NANORPC_IS_TOP_LEVEL})
option(NANORPC_BUILD_EXAMPLES "Build kv_server and kv_client examples" ${NANORPC_IS_TOP_LEVEL})
option(NANORPC_BUILD_BENCH "Build RPC and thread pool benchmarks" ${NANORPC_IS_TOP_LEVEL})
option(NANORPC_BUILD_DASHBOARD "Build KTUI-based benchmark dashboard" OFF)
option(NANORPC_ENABLE_INSTALL "Generate install target and CMake package config" ${NANORPC_IS_TOP_LEVEL})

if(NANORPC_ENABLE_ASAN AND NANORPC_ENABLE_TSAN)
    message(FATAL_ERROR "Cannot enable ASAN and TSAN simultaneously")
endif()

function(nanorpc_apply_warnings target)
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(${target} PRIVATE -Wno-nullability-extension)
    endif()
endfunction()

function(nanorpc_apply_sanitizers target scope)
    if(NANORPC_ENABLE_ASAN)
        target_compile_options(${target} ${scope}
            $<BUILD_INTERFACE:-fsanitize=address,undefined>
            $<BUILD_INTERFACE:-fno-sanitize-recover=all>
            $<BUILD_INTERFACE:-fno-omit-frame-pointer>
            $<BUILD_INTERFACE:-g>)
        target_link_options(${target} ${scope}
            $<BUILD_INTERFACE:-fsanitize=address,undefined>)
    elseif(NANORPC_ENABLE_TSAN)
        target_compile_options(${target} ${scope}
            $<BUILD_INTERFACE:-fsanitize=thread>
            $<BUILD_INTERFACE:-fno-omit-frame-pointer>
            $<BUILD_INTERFACE:-g>)
        target_link_options(${target} ${scope}
            $<BUILD_INTERFACE:-fsanitize=thread>)
    endif()
endfunction()

function(nanorpc_configure_target target feature_scope sanitizer_scope)
    set_target_properties(${target} PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF)
    target_compile_features(${target} ${feature_scope} cxx_std_17)
    nanorpc_apply_warnings(${target})
    nanorpc_apply_sanitizers(${target} ${sanitizer_scope})
endfunction()

find_package(Threads REQUIRED)

# Prefer modern CONFIG mode (Protobuf v22+ with Abseil), fallback to Module mode (Linux apt)
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
    find_package(Protobuf REQUIRED)
endif()

if(TARGET protobuf::protoc)
    set(NANORPC_PROTOC_CMD $<TARGET_FILE:protobuf::protoc>)
else()
    find_program(PROTOC_EXECUTABLE protoc REQUIRED)
    set(NANORPC_PROTOC_CMD "${PROTOC_EXECUTABLE}")
endif()

# ============================================================================
# Stage 1: C++ Object Model, Memory Layout, Pointer/Ref & Linking Labs
# ============================================================================
if(NANORPC_BUILD_LABS)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/labs/01_vtable_inspector.cpp")
        add_executable(lab01_vtable labs/01_vtable_inspector.cpp)
        nanorpc_configure_target(lab01_vtable PRIVATE PRIVATE)
        target_compile_options(lab01_vtable PRIVATE -UNDEBUG)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/labs/02_memory_segments.cpp")
        add_executable(lab02_memory labs/02_memory_segments.cpp)
        nanorpc_configure_target(lab02_memory PRIVATE PRIVATE)
        target_compile_options(lab02_memory PRIVATE -UNDEBUG)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/labs/03_ptr_vs_ref_asm.cpp")
        add_executable(lab03_ptr_ref labs/03_ptr_vs_ref_asm.cpp)
        nanorpc_configure_target(lab03_ptr_ref PRIVATE PRIVATE)
        target_compile_options(lab03_ptr_ref PRIVATE -UNDEBUG)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/labs/04_link_relocation/caller_main.cpp")
        add_executable(lab04_linking
            labs/04_link_relocation/caller_main.cpp
            labs/04_link_relocation/math_provider.cpp
        )
        nanorpc_configure_target(lab04_linking PRIVATE PRIVATE)
        target_compile_options(lab04_linking PRIVATE -UNDEBUG)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/labs/05_virtual_inheritance.cpp")
        add_executable(lab05_virtual_inheritance labs/05_virtual_inheritance.cpp)
        nanorpc_configure_target(lab05_virtual_inheritance PRIVATE PRIVATE)
        target_compile_options(lab05_virtual_inheritance PRIVATE -UNDEBUG)
    endif()
endif()

# ============================================================================
# Core Library: nanorpc (pure library, excludes example kv_service.proto)
# ============================================================================
set(NANORPC_CORE_SOURCES
    src/log/async_logger.cpp
    src/net/buffer.cpp
    src/net/channel.cpp
    src/net/poller.cpp
    src/net/socket_address.cpp
    src/net/timer_queue.cpp
    src/net/event_loop.cpp
    src/net/tcp_connection.cpp
    src/net/tcp_server.cpp
    src/net/tcp_client.cpp
    src/rpc/frame_codec.cpp
    src/rpc/conn_pool.cpp
    src/rpc/circuit_breaker.cpp
    src/rpc/metrics.cpp
    src/rpc/rpc_context.cpp
    src/rpc/rpc_controller.cpp
    src/rpc/rpc_channel.cpp
    src/rpc/rpc_server.cpp
    src/rpc/balanced_rpc_channel.cpp
)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND NANORPC_CORE_SOURCES src/net/epoll_poller.cpp)
elseif(APPLE OR CMAKE_SYSTEM_NAME MATCHES "BSD")
    list(APPEND NANORPC_CORE_SOURCES src/net/kqueue_poller.cpp)
else()
    message(FATAL_ERROR "Unsupported platform: ${CMAKE_SYSTEM_NAME} (requires Linux epoll or macOS/BSD kqueue)")
endif()

set(NANORPC_META_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
set(NANORPC_META_SRC "${NANORPC_META_GEN_DIR}/rpc_meta.pb.cc")
set(NANORPC_META_HDR "${NANORPC_META_GEN_DIR}/rpc_meta.pb.h")
file(MAKE_DIRECTORY "${NANORPC_META_GEN_DIR}")

add_custom_command(
    OUTPUT "${NANORPC_META_SRC}" "${NANORPC_META_HDR}"
    COMMAND ${NANORPC_PROTOC_CMD}
    ARGS --cpp_out=${NANORPC_META_GEN_DIR} -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
         "${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_meta.proto"
    DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_meta.proto"
    COMMENT "Generating C++ Protobuf sources for rpc_meta.proto"
)

add_library(nanorpc STATIC
    ${NANORPC_CORE_SOURCES}
    "${NANORPC_META_SRC}"
    "${NANORPC_META_HDR}"
)
add_library(nanorpc::nanorpc ALIAS nanorpc)
nanorpc_configure_target(nanorpc PUBLIC PUBLIC)

include(GNUInstallDirs)
target_include_directories(nanorpc
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<BUILD_INTERFACE:${NANORPC_META_GEN_DIR}>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

if(TARGET protobuf::libprotobuf)
    target_link_libraries(nanorpc PUBLIC Threads::Threads protobuf::libprotobuf)
else()
    target_include_directories(nanorpc PUBLIC ${Protobuf_INCLUDE_DIRS})
    target_link_libraries(nanorpc PUBLIC Threads::Threads ${Protobuf_LIBRARIES})
endif()

# ============================================================================
# Example/Test-only KV Service Protobuf Library (decoupled from nanorpc)
# ============================================================================
if(NANORPC_BUILD_EXAMPLES OR NANORPC_BUILD_BENCH OR NANORPC_BUILD_TESTS)
    set(NANORPC_KV_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated_kv")
    set(NANORPC_KV_SRC "${NANORPC_KV_GEN_DIR}/kv_service.pb.cc")
    set(NANORPC_KV_HDR "${NANORPC_KV_GEN_DIR}/kv_service.pb.h")
    file(MAKE_DIRECTORY "${NANORPC_KV_GEN_DIR}")

    add_custom_command(
        OUTPUT "${NANORPC_KV_SRC}" "${NANORPC_KV_HDR}"
        COMMAND ${NANORPC_PROTOC_CMD}
        ARGS --cpp_out=${NANORPC_KV_GEN_DIR} -I ${CMAKE_CURRENT_SOURCE_DIR}/proto
             "${CMAKE_CURRENT_SOURCE_DIR}/proto/kv_service.proto"
        DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/proto/kv_service.proto"
        COMMENT "Generating C++ Protobuf sources for kv_service.proto"
    )

    add_library(nanorpc_kv_proto STATIC "${NANORPC_KV_SRC}" "${NANORPC_KV_HDR}")
    nanorpc_configure_target(nanorpc_kv_proto PUBLIC PUBLIC)
    target_include_directories(nanorpc_kv_proto PUBLIC "${NANORPC_KV_GEN_DIR}")
    if(TARGET protobuf::libprotobuf)
        target_link_libraries(nanorpc_kv_proto PUBLIC protobuf::libprotobuf)
    else()
        target_include_directories(nanorpc_kv_proto PUBLIC ${Protobuf_INCLUDE_DIRS})
        target_link_libraries(nanorpc_kv_proto PUBLIC ${Protobuf_LIBRARIES})
    endif()
endif()

# ============================================================================
# Tests
# ============================================================================
if(NANORPC_BUILD_TESTS OR NANORPC_BUILD_DASHBOARD)
    enable_testing()
endif()

if(NANORPC_BUILD_TESTS)
    function(nanorpc_add_test TEST_NAME TEST_SRC)
        if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/${TEST_SRC}")
            add_executable(${TEST_NAME} "${TEST_SRC}")
            nanorpc_configure_target(${TEST_NAME} PRIVATE PRIVATE)
            target_compile_options(${TEST_NAME} PRIVATE -UNDEBUG)
            target_link_libraries(${TEST_NAME} PRIVATE nanorpc::nanorpc ${ARGN})
            add_test(NAME ${TEST_NAME} COMMAND ${TEST_NAME})
        endif()
    endfunction()

    nanorpc_add_test(test_thread_pool tests/test_thread_pool.cpp)
    nanorpc_add_test(test_async_logger tests/test_async_logger.cpp)
    nanorpc_add_test(test_reactor_net tests/test_reactor_net.cpp)
    nanorpc_add_test(test_rpc_framework tests/test_rpc_framework.cpp nanorpc_kv_proto)
    nanorpc_add_test(test_rpc_reliability tests/test_rpc_reliability.cpp)
    nanorpc_add_test(test_work_stealing_pool tests/test_work_stealing_pool.cpp)
    nanorpc_add_test(test_load_balancer tests/test_load_balancer.cpp)
    nanorpc_add_test(test_rpc_e2e_reliability tests/test_rpc_e2e_reliability.cpp nanorpc_kv_proto)
    nanorpc_add_test(test_rpc_interceptors_deadline tests/test_rpc_interceptors_deadline.cpp nanorpc_kv_proto)
    nanorpc_add_test(test_circuit_breaker_hedging tests/test_circuit_breaker_hedging.cpp nanorpc_kv_proto)
    nanorpc_add_test(test_metrics_graceful_shutdown tests/test_metrics_graceful_shutdown.cpp nanorpc_kv_proto)

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_bench_parser.cpp" AND
       EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/dashboard/bench_parser.cpp")
        add_executable(test_bench_parser
            tests/test_bench_parser.cpp
            dashboard/bench_parser.cpp
        )
        nanorpc_configure_target(test_bench_parser PRIVATE PRIVATE)
        target_include_directories(test_bench_parser PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/dashboard")
        target_compile_options(test_bench_parser PRIVATE -UNDEBUG -fno-exceptions -fno-rtti)
        add_test(NAME test_bench_parser COMMAND test_bench_parser)
    endif()
endif()

# ============================================================================
# Examples & Benchmarks
# ============================================================================
if(NANORPC_BUILD_EXAMPLES)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/examples/kv_server.cpp")
        add_executable(kv_server examples/kv_server.cpp)
        nanorpc_configure_target(kv_server PRIVATE PRIVATE)
        target_link_libraries(kv_server PRIVATE nanorpc::nanorpc nanorpc_kv_proto)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/examples/kv_client.cpp")
        add_executable(kv_client examples/kv_client.cpp)
        nanorpc_configure_target(kv_client PRIVATE PRIVATE)
        target_link_libraries(kv_client PRIVATE nanorpc::nanorpc nanorpc_kv_proto)
    endif()
endif()

if(NANORPC_BUILD_BENCH)
    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/bench/rpc_bench.cpp")
        add_executable(rpc_bench bench/rpc_bench.cpp)
        nanorpc_configure_target(rpc_bench PRIVATE PRIVATE)
        target_link_libraries(rpc_bench PRIVATE nanorpc::nanorpc nanorpc_kv_proto)
    endif()

    if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/bench/thread_pool_bench.cpp")
        add_executable(thread_pool_bench bench/thread_pool_bench.cpp)
        nanorpc_configure_target(thread_pool_bench PRIVATE PRIVATE)
        target_include_directories(thread_pool_bench PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include")
        target_link_libraries(thread_pool_bench PRIVATE Threads::Threads)
    endif()
endif()

# ============================================================================
# Optional KTUI Benchmark Dashboard (C++20, macOS, mutually exclusive with sanitizers)
# ============================================================================
if(NANORPC_BUILD_DASHBOARD)
    if(NANORPC_ENABLE_ASAN OR NANORPC_ENABLE_TSAN)
        message(FATAL_ERROR "Dashboard cannot be built with sanitizers")
    endif()
    add_subdirectory(dashboard)
endif()

# ============================================================================
# Install & Package Config Export (find_package(nanorpc CONFIG REQUIRED))
# ============================================================================
if(NANORPC_ENABLE_INSTALL)
    if(NANORPC_ENABLE_ASAN OR NANORPC_ENABLE_TSAN)
        message(STATUS "Skipping nanorpc install/export targets for sanitizer-instrumented build")
    else()
    include(CMakePackageConfigHelpers)

    install(TARGETS nanorpc
        EXPORT nanorpcTargets
        ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
        LIBRARY DESTINATION "${CMAKE_INSTALL_LIBDIR}"
        RUNTIME DESTINATION "${CMAKE_INSTALL_BINDIR}"
    )

    install(DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/include/nanorpc"
        DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    )

    install(FILES "${NANORPC_META_HDR}"
        DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}"
    )

    install(FILES "${CMAKE_CURRENT_SOURCE_DIR}/proto/rpc_meta.proto"
        DESTINATION "${CMAKE_INSTALL_DATADIR}/nanorpc/proto"
    )

    install(EXPORT nanorpcTargets
        FILE nanorpcTargets.cmake
        NAMESPACE nanorpc::
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/nanorpc"
    )

    configure_package_config_file(
        "${CMAKE_CURRENT_SOURCE_DIR}/cmake/nanorpcConfig.cmake.in"
        "${CMAKE_CURRENT_BINARY_DIR}/nanorpcConfig.cmake"
        INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/nanorpc"
    )

    write_basic_package_version_file(
        "${CMAKE_CURRENT_BINARY_DIR}/nanorpcConfigVersion.cmake"
        VERSION ${PROJECT_VERSION}
        COMPATIBILITY SameMajorVersion
    )

    install(FILES
        "${CMAKE_CURRENT_BINARY_DIR}/nanorpcConfig.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/nanorpcConfigVersion.cmake"
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/nanorpc"
    )
    endif()
endif()
