#add_subdirectory(util)

#add_subdirectory(net)

#add_subdirectory(rpc)

file(GLOB_RECURSE NET_SRC ${CMAKE_CURRENT_SOURCE_DIR}/*.cpp)
add_library(mynet SHARED ${NET_SRC})