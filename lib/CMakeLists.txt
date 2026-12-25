set(NAME "${CMAKE_PROJECT_NAME}_core")
add_library(${NAME})
target_sources(${NAME} PRIVATE foo.cpp)
target_compile_options(
  ${NAME} PRIVATE "$<$<CONFIG:Debug>:-Wall;-Wextra;-Werror;-Wpedantic>")
target_compile_definitions(${NAME} PUBLIC MSG_LOG_LEVEL=${MSG_LOG_LEVEL})
