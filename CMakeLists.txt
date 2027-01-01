cmake_minimum_required(VERSION 3.25)
project(chtcp VERSION 0.1.0 LANGUAGES CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

option(CHTCP_BUILD_TESTS "Build transport tests" ${PROJECT_IS_TOP_LEVEL})
option(CHTCP_BUILD_EXAMPLES "Build TCP examples" ${PROJECT_IS_TOP_LEVEL})
option(CHTCP_ENABLE_TLS "Enable TLS through OpenSSL" OFF)
find_package(Threads REQUIRED)
find_package(libuv CONFIG REQUIRED)

add_library(chtcp STATIC src/runtime.cpp src/tcp.cpp)
add_library(chtcp::chtcp ALIAS chtcp)
target_compile_features(chtcp PUBLIC cxx_std_20)
target_include_directories(chtcp PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(chtcp PUBLIC Threads::Threads
  $<IF:$<TARGET_EXISTS:libuv::uv_a>,libuv::uv_a,libuv::uv>)
if(CHTCP_ENABLE_TLS)
  find_package(OpenSSL 3 REQUIRED)
  target_link_libraries(chtcp PUBLIC OpenSSL::SSL)
  target_compile_definitions(chtcp PUBLIC CHTCP_HAS_TLS=1)
endif()
if(WIN32)
  target_compile_definitions(chtcp PUBLIC _WIN32_WINNT=0x0A00)
  target_compile_definitions(chtcp PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
  target_link_libraries(chtcp PUBLIC ws2_32)
endif()
if(MSVC)
  target_compile_options(chtcp PRIVATE /W4 /permissive- /utf-8 /Zc:preprocessor)
else()
  target_compile_options(chtcp PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(CHTCP_BUILD_TESTS)
  enable_testing()
  add_executable(chtcp_tests tests/tcp.cpp)
  target_link_libraries(chtcp_tests PRIVATE chtcp::chtcp)
  add_test(NAME chtcp.loopback COMMAND chtcp_tests)
  set_tests_properties(chtcp.loopback PROPERTIES TIMEOUT 60)
endif()
if(CHTCP_BUILD_EXAMPLES)
  add_executable(chtcp_echo examples/echo.cpp)
  target_link_libraries(chtcp_echo PRIVATE chtcp::chtcp)
endif()

set(package_dir ${CMAKE_INSTALL_LIBDIR}/cmake/chtcp)
install(TARGETS chtcp EXPORT chtcpTargets ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT chtcpTargets NAMESPACE chtcp:: DESTINATION ${package_dir})
configure_package_config_file(cmake/chtcpConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/chtcpConfig.cmake INSTALL_DESTINATION ${package_dir})
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/chtcpConfigVersion.cmake
  VERSION ${PROJECT_VERSION} COMPATIBILITY SameMinorVersion)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/chtcpConfig.cmake
              ${CMAKE_CURRENT_BINARY_DIR}/chtcpConfigVersion.cmake DESTINATION ${package_dir})
