add_executable(rpc_demo main.cpp)
target_link_libraries(rpc_demo PRIVATE myrpc)
set_target_properties(rpc_demo PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})

add_executable(kv_demo cluster.cpp)
target_link_libraries(kv_demo PRIVATE mykv)
set_target_properties(kv_demo PROPERTIES RUNTIME_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})
