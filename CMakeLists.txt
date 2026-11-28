cmake_minimum_required(VERSION 3.25)

project(dsoc
    VERSION 0.1.0
    DESCRIPTION "Distributed Shard Ownership & Coordination System"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(DSOC_WERROR "Treat compiler warnings as errors" ON)
option(DSOC_BUILD_TESTS "Build the test suites" ON)
set(DSOC_SANITIZER "" CACHE STRING
    "Sanitizers to enable: empty, 'address,undefined', or 'thread'")

# --- Warnings -----------------------------------------------------------------
# Applied only to this project's targets (via dsoc_compile_options), never to
# third-party code.
add_library(dsoc_compile_options INTERFACE)
target_compile_options(dsoc_compile_options INTERFACE
    -Wall
    -Wextra
    -Wpedantic
    -Wshadow
    -Wnon-virtual-dtor
    -Wold-style-cast
    -Wcast-align
    -Wconversion
    -Wsign-conversion
    -Wnull-dereference
    -Wdouble-promotion
    -Wformat=2
    -Wimplicit-fallthrough
    $<$<BOOL:${DSOC_WERROR}>:-Werror>)

# --- Sanitizers ---------------------------------------------------------------
# Applied globally so every translation unit and the link step agree.
if(DSOC_SANITIZER)
    if(NOT DSOC_SANITIZER MATCHES "^(address,undefined|address|undefined|thread)$")
        message(FATAL_ERROR "Unsupported DSOC_SANITIZER value: '${DSOC_SANITIZER}'")
    endif()
    add_compile_options(-fsanitize=${DSOC_SANITIZER} -fno-omit-frame-pointer)
    add_link_options(-fsanitize=${DSOC_SANITIZER})
    if(DSOC_SANITIZER MATCHES "undefined")
        add_compile_options(-fno-sanitize-recover=undefined)
    endif()
    message(STATUS "Sanitizers enabled: ${DSOC_SANITIZER}")
endif()

enable_testing()

add_subdirectory(src)

if(DSOC_BUILD_TESTS)
    add_subdirectory(tests)
endif()
