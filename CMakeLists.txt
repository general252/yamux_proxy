cmake_minimum_required(VERSION 3.16)
project(yproxy VERSION 0.1.0 LANGUAGES C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

option(YP_BUILD_TESTS "Build the unit tests" ON)
option(YP_BUILD_EXAMPLES "Build the example proxy binary" ON)
option(YP_ENABLE_TLS "Enable TLS so wss:// endpoints work" OFF)

add_library(yproxy STATIC
  src/yp_util.c
  src/yp_client.c
  third_party/mongoose/mongoose.c)

target_include_directories(yproxy
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
          ${CMAKE_CURRENT_SOURCE_DIR}/third_party/mongoose)

if(YP_ENABLE_TLS)
  target_compile_definitions(yproxy PUBLIC MG_TLS=MG_TLS_OPENSSL)
  find_package(OpenSSL REQUIRED)
  target_link_libraries(yproxy PUBLIC OpenSSL::SSL OpenSSL::Crypto)
else()
  target_compile_definitions(yproxy PUBLIC MG_TLS=MG_TLS_NONE)
endif()

if(WIN32)
  target_link_libraries(yproxy PUBLIC ws2_32)
endif()

if(MSVC)
  target_compile_options(yproxy PRIVATE /W4)
else()
  target_compile_options(yproxy PRIVATE -Wall -Wextra)
endif()

if(YP_BUILD_EXAMPLES)
  add_executable(yp_proxy examples/yp_proxy_main.c)
  target_link_libraries(yp_proxy PRIVATE yproxy)
  if(NOT MSVC)
    target_compile_options(yp_proxy PRIVATE -Wall -Wextra)
  endif()
endif()

if(YP_BUILD_TESTS)
  enable_testing()
  target_compile_definitions(yproxy PRIVATE YP_TEST_HOOKS)
  add_executable(yproxy_tests tests/test_unit.c)
  target_link_libraries(yproxy_tests PRIVATE yproxy)
  target_compile_definitions(yproxy_tests PRIVATE YP_TEST_HOOKS)
  target_include_directories(yproxy_tests PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/mongoose)
  if(NOT MSVC)
    target_compile_options(yproxy_tests PRIVATE -Wall -Wextra)
  endif()
  add_test(NAME yproxy_tests COMMAND yproxy_tests)
endif()
