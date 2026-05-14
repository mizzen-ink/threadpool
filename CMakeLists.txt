cmake_minimum_required(VERSION 3.20)
project(threadpool)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${PROJECT_SOURCE_DIR}/bin)

# 头文件目录
include_directories(${PROJECT_SOURCE_DIR}/include)

# 源文件
file(GLOB SOURCES ${PROJECT_SOURCE_DIR}/src/*.cpp)

# 生成可执行文件
add_executable(thread_pool_test src/main.cpp ${SOURCES})


# 链接线程库
target_link_libraries(thread_pool_test pthread)
