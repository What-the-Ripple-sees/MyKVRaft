find_package(Threads REQUIRED)
set(EXECUTABLE_OUTPUT_PATH ${CMAKE_CURRENT_BINARY_DIR})

add_executable(timer_test TimerTest.cpp ../src/util/MyTimer.cpp)
target_link_libraries(timer_test PRIVATE Threads::Threads)
add_test(NAME timer_queue COMMAND timer_test)

add_executable(event_loop_timer_test EventLoopTimerTest.cpp)
target_link_libraries(event_loop_timer_test PRIVATE mynet Threads::Threads)
add_test(NAME event_loop_timer COMMAND event_loop_timer_test)
set_tests_properties(timer_queue event_loop_timer PROPERTIES TIMEOUT 5)
