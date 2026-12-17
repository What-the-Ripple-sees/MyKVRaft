# 设置cmake的最低版本和项目名称
cmake_minimum_required(VERSION 3.10)
project(MyKVRaft)

set(CMAKE_CXX_STANDARD 17)
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Debug)
endif()

# 设置项目可执行文件输出的路径
set(EXECUTABLE_OUTPUT_PATH ${PROJECT_BINARY_DIR}/bin)
# 设置项目库文件输出的路径
set(LIBRARY_OUTPUT_PATH ${PROJECT_BINARY_DIR}/lib)

# 设置项目编译头文件搜索路径 -I
include_directories(${PROJECT_SOURCE_DIR}/include)

find_package(Threads REQUIRED)
find_package(Protobuf REQUIRED)
add_subdirectory(proto)
add_subdirectory(src)
# example包含了使用的示例代码
add_subdirectory(example)

include(CTest)
if(BUILD_TESTING)
    add_subdirectory(tests)
endif()
