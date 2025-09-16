cmake_minimum_required(VERSION 3.10)
project(netlib_example LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)


include(cmake/CPM.cmake)

CPMAddPackage(
  NAME Boost
  VERSION 1.83.0
  GITHUB_REPOSITORY "boostorg/boost"
  GIT_TAG "boost-1.83.0"
)


# find_package(Boost REQUIRED COMPONENTS system thread)
# if(NOT Boost_FOUND)
#   message(FATAL_ERROR "Boost required")
# endif()

# include_directories(${Boost_INCLUDE_DIRS} include)
include_directories(include)

add_executable(server examples/server_main.cpp)
# target_link_libraries(server PRIVATE ${Boost_LIBRARIES})
target_link_libraries(server PRIVATE
                        Boost::asio
                        Boost::thread
                     )

add_executable(client examples/client_main.cpp)
# target_link_libraries(client PRIVATE ${Boost_LIBRARIES})
target_link_libraries(client PRIVATE
                        Boost::asio
                        Boost::thread
                     )

