set(N third_party/ncmesh-0.3.1)
set(K third_party/mlkem-native-2.1.0/mlkem)
set(D third_party/mldsa-native-2.1.0/mldsa)
file(GLOB CORE "${N}/src/*.c")
idf_component_register(SRCS ${CORE} lib/backend_mbedtls.c lib/nl_mesh.c lib/nl_cover.c lib/nl_mesh_net.c lib/nl_viewer.c "${K}/mlkem_native.c" "${D}/mldsa_native.c"
    INCLUDE_DIRS "${N}/include" "${N}" lib PRIV_INCLUDE_DIRS "${K}" "${D}" REQUIRES mbedtls lwip)
target_compile_options(${COMPONENT_LIB} PRIVATE -include "${CMAKE_CURRENT_LIST_DIR}/lib/pq_config.h" -O2 -Wno-type-limits)
# False alarms: PB_WRITE compares the size with the buffer before it writes, GCC loses sight of that
set_source_files_properties("${N}/src/keys.c" PROPERTIES COMPILE_OPTIONS "-Wno-array-bounds;-Wno-stringop-overflow")
