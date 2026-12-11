file(GLOB NET_SRC ${CMAKE_CURRENT_SOURCE_DIR}/*.cpp)
add_library(net SHARED ${NET_SRC})