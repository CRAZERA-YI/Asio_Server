# target_link_directories 是 3.13 才有的命令,所以最低版本要写 3.13
cmake_minimum_required(VERSION 3.13)

project(Server LANGUAGES CXX)

# 设置 C++ 标准(代码里没有用到 C++14 之后的特性)
set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# 编译选项
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

# 输出目录设置
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_SOURCE_DIR}/)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_SOURCE_DIR}/build/lib)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_SOURCE_DIR}/build/lib)

# 查找 Boost 库。Asio 是纯头文件库,没有名为 asio 的组件,
# 这里只能要求 system(1.69 之后 system 也已经是头文件实现了)
find_package(Boost REQUIRED COMPONENTS system)

# std::thread 需要 Threads
find_package(Threads REQUIRED)

# 查找 jsoncpp
find_package(PkgConfig REQUIRED)
pkg_check_modules(JSONCPP REQUIRED jsoncpp)

if(NOT JSONCPP_FOUND)
  message(
    FATAL_ERROR
      "jsoncpp not found, please install it (e.g. apt install libjsoncpp-dev)")
endif()

# 收集源文件
file(GLOB SOURCES ${CMAKE_SOURCE_DIR}/main.cpp ${CMAKE_SOURCE_DIR}/src/*.cpp)

# 头文件目录
include_directories(${CMAKE_SOURCE_DIR}/include ${Boost_INCLUDE_DIRS}
                    ${JSONCPP_INCLUDE_DIRS})

# 生成可执行文件
add_executable(${PROJECT_NAME} ${SOURCES})

# -Wall -Wextra 只对 GCC/Clang 有效,MSVC 需要 -utf-8 才处理得了源码里的中文
if(MSVC)
  target_compile_options(${PROJECT_NAME} PRIVATE /utf-8)
else()
  target_compile_options(${PROJECT_NAME} PRIVATE -Wall -Wextra)
endif()

# 链接库
target_link_libraries(${PROJECT_NAME} PRIVATE ${Boost_LIBRARIES}
                                              ${JSONCPP_LIBRARIES}
                                              Threads::Threads)

# 指定库目录(pkg-config 没给目录时不要调用,否则参数列表为空)
if(JSONCPP_LIBRARY_DIRS)
  target_link_directories(${PROJECT_NAME} PRIVATE ${JSONCPP_LIBRARY_DIRS})
endif()
