file(GLOB Z lib/common/*.c lib/compress/*.c lib/decompress/*.c)
idf_component_register(SRCS ${Z} INCLUDE_DIRS lib)
target_compile_options(${COMPONENT_LIB} PRIVATE -O2 -w -DZSTD_LEGACY_SUPPORT=0 -DZSTD_DISABLE_ASM -DZSTD_NO_INTRINSICS -DZSTD_NOBENCH)
