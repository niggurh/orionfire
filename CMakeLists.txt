cmake_minimum_required(VERSION 3.16)
project(lob_fast LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)  # Changed from 20 to 17
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_BUILD_TYPE Release)

find_package(Python3 COMPONENTS Interpreter Development REQUIRED)
include(FetchContent)

# Dependencies
FetchContent_Declare(pybind11 GIT_REPOSITORY https://github.com/pybind/pybind11.git GIT_TAG v2.13.4)
FetchContent_Declare(nlohmann_json GIT_REPOSITORY https://github.com/nlohmann/json.git GIT_TAG v3.11.3)
FetchContent_Declare(cpr GIT_REPOSITORY https://github.com/libcpr/cpr.git GIT_TAG 1.10.5)
FetchContent_Declare(websocketpp GIT_REPOSITORY https://github.com/zaphoyd/websocketpp.git GIT_TAG 0.8.2)
FetchContent_Declare(asio GIT_REPOSITORY https://github.com/chriskohlhoff/asio.git GIT_TAG asio-1-30-2)

FetchContent_MakeAvailable(pybind11 nlohmann_json cpr websocketpp asio)

include_directories(
    ${websocketpp_SOURCE_DIR}
    ${asio_SOURCE_DIR}/asio/include
)

# Global compile definitions
add_compile_definitions(
    ASIO_STANDALONE
    _WEBSOCKETPP_NO_LOGGING_
    _WEBSOCKETPP_CPP11_TYPE_TRAITS_
    _WEBSOCKETPP_CPP11_FUNCTIONAL_
    _WEBSOCKETPP_CPP11_MEMORY_
    _WEBSOCKETPP_CPP11_RANDOM_DEVICE_
    _WEBSOCKETPP_CPP11_THREAD_
    _WEBSOCKETPP_CPP11_CHRONO_
    _WEBSOCKETPP_CPP11_SYSTEM_ERROR_
)

pybind11_add_module(lob_fast lob_fast_all.cpp)
target_link_libraries(lob_fast PRIVATE cpr::cpr nlohmann_json::nlohmann_json)