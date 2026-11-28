add_library(dsoc_core
    core/configuration/config.cpp
    core/logging/logging.cpp)
target_include_directories(dsoc_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(dsoc_core PRIVATE dsoc_compile_options)

add_executable(dsoc-node main.cpp)
target_link_libraries(dsoc-node PRIVATE dsoc_core dsoc_compile_options)
