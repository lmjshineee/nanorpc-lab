# ============================================================================
# NanoRPC 压测面板（可选构建，C++20 + KerneTile/KTUI）
# 仅由根 CMakeLists 的 NANORPC_BUILD_DASHBOARD=ON 引入。
# ============================================================================

if(NOT TARGET rpc_bench)
    message(FATAL_ERROR "nanorpc_dashboard 需要 rpc_bench target（bench/rpc_bench.cpp）")
endif()

set(KERNETILE_PINNED_SHA "4db2937d10736eec62f3e7beeded912ea5830732" CACHE STRING
    "KerneTile (KTUI) 锁定的提交 SHA")
set(KERNETILE_LOCAL_DIR "" CACHE PATH
    "离线构建时指向本地 KerneTile 源码目录（留空则通过 FetchContent 联网拉取锁定 SHA）")

# 根工程是 C++17；这里把 C++20 限定在 dashboard 子目录（KTUI 需要），不动全局变量
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(APPLE)
    enable_language(OBJCXX)
    set(CMAKE_OBJCXX_STANDARD 20)
    set(CMAKE_OBJCXX_STANDARD_REQUIRED ON)
    set(CMAKE_OBJCXX_EXTENSIONS OFF)
endif()

# 关闭 KerneTile 自带的 examples / tests（普通变量，遵守 CMP0077，不污染 cache）
set(KERNETILE_BUILD_KTUI ON)
set(KERNETILE_BUILD_EXAMPLES OFF)
set(KERNETILE_BUILD_CORE_TESTS OFF)
set(BUILD_TESTING OFF)

if(KERNETILE_LOCAL_DIR)
    if(NOT EXISTS "${KERNETILE_LOCAL_DIR}/KTUI/CMakeLists.txt")
        message(FATAL_ERROR "KERNETILE_LOCAL_DIR=${KERNETILE_LOCAL_DIR} 不是有效的 KerneTile 源码目录")
    endif()
    message(STATUS "Dashboard: 使用本地 KerneTile: ${KERNETILE_LOCAL_DIR}")
    if(EXISTS "${KERNETILE_LOCAL_DIR}/.git/HEAD")
        execute_process(
            COMMAND git -C "${KERNETILE_LOCAL_DIR}" rev-parse HEAD
            OUTPUT_VARIABLE _kt_local_sha
            OUTPUT_STRIP_TRAILING_WHITESPACE
            ERROR_QUIET)
        if(_kt_local_sha AND NOT _kt_local_sha STREQUAL KERNETILE_PINNED_SHA)
            message(WARNING
                "本地 KerneTile SHA (${_kt_local_sha}) 与锁定 SHA (${KERNETILE_PINNED_SHA}) 不一致")
        endif()
    endif()
    add_subdirectory("${KERNETILE_LOCAL_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/kernetile" EXCLUDE_FROM_ALL)
else()
    include(FetchContent)
    FetchContent_Declare(kernetile
        GIT_REPOSITORY https://github.com/Laster-dev/KerneTile.git
        GIT_TAG ${KERNETILE_PINNED_SHA}
        GIT_SHALLOW FALSE)
    FetchContent_MakeAvailable(kernetile)
endif()

# 第三方 target 屏蔽根工程继承下来的 -Wpedantic 告警（只作用于 KerneTile 自身）；
# 零异常/零 RTTI 由 KerneTile 顶层 CMake 自己设置，这里不重复强加。
# target 名单缺失说明上游改名或结构变化，直接报错而不是静默跳过。
foreach(_kt_target
        ktui_pal
        kernetile_tile
        kernetile_hal
        kernetile_text
        kernetile_fx
        kernetile_input
        kernetile_platform
        kernetile_cpu
        kernetile_engine)
    if(NOT TARGET ${_kt_target})
        message(FATAL_ERROR "找不到 KerneTile target: ${_kt_target}（上游可能已改名或调整结构，请核对锁定 SHA）")
    endif()
    target_compile_options(${_kt_target} PRIVATE -Wno-pedantic)
endforeach()

add_executable(nanorpc_dashboard
    main.cpp
    bench_runner.cpp
    bench_parser.cpp
)
target_compile_features(nanorpc_dashboard PRIVATE cxx_std_20)
# GUI 代码不使用异常/RTTI（与 KTUI 约定一致），保持自身代码严格告警
target_compile_options(nanorpc_dashboard PRIVATE -Wall -Wextra -Wpedantic -fno-exceptions -fno-rtti)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    target_compile_options(nanorpc_dashboard PRIVATE -Wno-nullability-extension)
endif()
target_include_directories(nanorpc_dashboard PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(nanorpc_dashboard PRIVATE ktui_pal kernetile_engine)
target_compile_definitions(nanorpc_dashboard PRIVATE
    NANORPC_RPC_BENCH_PATH="$<TARGET_FILE:rpc_bench>")
add_dependencies(nanorpc_dashboard rpc_bench)

# ---------------------------------------------------------------------------
# 解析器单元测试（C++17，不依赖 KTUI；若根工程已注册则不重复创建）
# ---------------------------------------------------------------------------
if(NOT TARGET test_bench_parser AND EXISTS "${PROJECT_SOURCE_DIR}/tests/test_bench_parser.cpp")
    add_executable(test_bench_parser
        "${PROJECT_SOURCE_DIR}/tests/test_bench_parser.cpp"
        bench_parser.cpp
    )
    target_include_directories(test_bench_parser PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    target_compile_features(test_bench_parser PRIVATE cxx_std_17)
    # 子目录 C++20 只服务于 KTUI；解析器测试固定用 C++17 编译
    set_target_properties(test_bench_parser PROPERTIES
        CXX_STANDARD 17
        CXX_STANDARD_REQUIRED ON
        CXX_EXTENSIONS OFF)
    target_compile_options(test_bench_parser PRIVATE -Wall -Wextra -Wpedantic -UNDEBUG -fno-exceptions -fno-rtti)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(test_bench_parser PRIVATE -Wno-nullability-extension)
    endif()
    add_test(NAME test_bench_parser COMMAND test_bench_parser)
endif()
