find_package(GTest REQUIRED)
include(GoogleTest)

add_executable(dsoc_unit_tests
    unit/config_test.cpp
    unit/logging_test.cpp)
target_link_libraries(dsoc_unit_tests PRIVATE dsoc_core dsoc_compile_options GTest::gtest_main)
target_compile_definitions(dsoc_unit_tests PRIVATE DSOC_SOURCE_DIR="${PROJECT_SOURCE_DIR}")

# PRE_TEST: discover tests when ctest runs rather than at build time, so test
# binaries run with the test preset's environment (e.g. sanitizer options).
gtest_discover_tests(dsoc_unit_tests DISCOVERY_MODE PRE_TEST)
