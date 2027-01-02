# NormFS for ESP-IDF projects as a component. The same sources are built with gcc for the tests: pc/build.sh
file(GLOB SOURCES "${CMAKE_CURRENT_LIST_DIR}/lib/*.c" "${CMAKE_CURRENT_LIST_DIR}/third_party/normfs-0.7.10/src/*.c"
    "${CMAKE_CURRENT_LIST_DIR}/third_party/zstd-1.6.0/lib/common/*.c" "${CMAKE_CURRENT_LIST_DIR}/third_party/zstd-1.6.0/lib/compress/*.c"
    "${CMAKE_CURRENT_LIST_DIR}/third_party/zstd-1.6.0/lib/decompress/*.c")
idf_component_register(SRCS ${SOURCES}
    INCLUDE_DIRS "lib" "third_party/normfs-0.7.10/include" "third_party/normfs-0.7.10/gremlin"
    PRIV_INCLUDE_DIRS "third_party/zstd-1.6.0/lib"
    REQUIRES mbedtls lwip vfs)
file(GLOB ZSTD "${CMAKE_CURRENT_LIST_DIR}/third_party/zstd-1.6.0/lib/*/*.c")
set_source_files_properties(${ZSTD} PROPERTIES COMPILE_OPTIONS "-w;-O2")
target_compile_options(${COMPONENT_LIB} PRIVATE -Wno-type-limits -DZSTD_LEGACY_SUPPORT=0 -DZSTD_DISABLE_ASM -DZSTD_NO_INTRINSICS)
