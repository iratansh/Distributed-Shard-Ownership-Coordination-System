find_package(GTest REQUIRED)
include(GoogleTest)

# Shared test helpers (tests/support).
add_library(dsoc_test_support INTERFACE)
target_include_directories(dsoc_test_support INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(dsoc_unit_tests
    unit/byte_buffer_test.cpp
    unit/config_test.cpp
    unit/connection_test.cpp
    unit/event_loop_test.cpp
    unit/frame_test.cpp
    unit/logging_test.cpp
    unit/tcp_primitives_test.cpp)
target_link_libraries(dsoc_unit_tests PRIVATE
    dsoc_networking dsoc_test_support dsoc_compile_options GTest::gtest_main)
target_compile_definitions(dsoc_unit_tests PRIVATE DSOC_SOURCE_DIR="${PROJECT_SOURCE_DIR}")

add_executable(dsoc_integration_tests
    integration/echo_test.cpp)
target_link_libraries(dsoc_integration_tests PRIVATE
    dsoc_echo dsoc_test_support dsoc_compile_options GTest::gtest_main)

# PRE_TEST: discover tests when ctest runs rather than at build time, so test
# binaries run with the test preset's environment (e.g. sanitizer options).
gtest_discover_tests(dsoc_unit_tests DISCOVERY_MODE PRE_TEST PROPERTIES LABELS unit)
gtest_discover_tests(dsoc_integration_tests DISCOVERY_MODE PRE_TEST
    PROPERTIES LABELS integration TIMEOUT 120)
