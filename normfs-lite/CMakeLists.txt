# NormFS for ESP-IDF projects as a component. The same sources are built with gcc for the tests: pc/build.sh
file(GLOB SOURCES "${CMAKE_CURRENT_LIST_DIR}/lib/*.c" "${CMAKE_CURRENT_LIST_DIR}/third_party/normfs-0.7.10/src/*.c")
idf_component_register(SRCS ${SOURCES}
    INCLUDE_DIRS "lib" "third_party/normfs-0.7.10/include" "third_party/normfs-0.7.10/gremlin"
    REQUIRES mbedtls lwip vfs)
target_compile_options(${COMPONENT_LIB} PRIVATE -Wno-type-limits)
