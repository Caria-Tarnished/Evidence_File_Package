cmake_minimum_required(VERSION 3.16)

project(cpp_strategy_demo LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(cpp_strategy_demo cpp_strategy_demo.cpp)

option(QS_ENABLE_NLOHMANN_JSON "Enable nlohmann/json parsing" ON)
option(QS_FETCH_NLOHMANN_JSON "Fetch nlohmann/json if not found" OFF)

if(QS_ENABLE_NLOHMANN_JSON)
  find_package(nlohmann_json CONFIG QUIET)
  if(NOT nlohmann_json_FOUND)
    if(QS_FETCH_NLOHMANN_JSON)
      include(FetchContent)
      FetchContent_Declare(
        nlohmann_json
        URL https://github.com/nlohmann/json/releases/download/v3.11.3/json.tar.xz
      )
      FetchContent_MakeAvailable(nlohmann_json)
    endif()
  endif()

  if(TARGET nlohmann_json::nlohmann_json)
    target_link_libraries(cpp_strategy_demo PRIVATE nlohmann_json::nlohmann_json)
    target_compile_definitions(cpp_strategy_demo PRIVATE QS_USE_NLOHMANN_JSON=1)
  endif()
endif()
