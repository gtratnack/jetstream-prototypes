cmake_minimum_required(VERSION 3.20)
project(processor LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(FetchContent)

# Official NATS C client (includes JetStream). TLS off to avoid an OpenSSL dependency in the demo.
set(NATS_BUILD_STREAMING OFF CACHE BOOL "" FORCE)
set(NATS_BUILD_WITH_TLS  OFF CACHE BOOL "" FORCE)
set(NATS_BUILD_EXAMPLES  OFF CACHE BOOL "" FORCE)
set(NATS_BUILD_LIB_SHARED OFF CACHE BOOL "" FORCE)
FetchContent_Declare(nats_c GIT_REPOSITORY https://github.com/nats-io/nats.c.git GIT_TAG v3.10.1)
FetchContent_Declare(json   URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
FetchContent_MakeAvailable(nats_c json)

add_executable(processor src/main.cpp)
target_link_libraries(processor PRIVATE nats_static nlohmann_json::nlohmann_json)
