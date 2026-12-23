cmake_minimum_required(VERSION 3.5...3.29)

project(unity_catalog)

# Unity Catalog is written against DuckDB's stable C++ API only
# (tools/cpp/duckdb_cpp.hpp): it includes nothing of the engine. It is built
# twice from the same sources: unity_catalog_extension, a static archive linked
# into the DuckDB binaries, and unity_catalog_loadable_extension
# (unity_catalog.duckdb_extension), which routes every engine call through the
# extension vtable. Tables are read and written through the delta extension.
# The sources of the engine-internal implementation in src/ are kept for
# reference while the port is in progress, and are not built.

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# REST responses and Delta logs are JSON, parsed with the yyjson DuckDB vendors.
# The static extension uses the copy linked into DuckDB, the loadable one
# compiles its own.
set(UC_INCLUDE_DIRS
    ${CMAKE_CURRENT_LIST_DIR}/src/v2/include ${DUCKDB_MODULE_BASE_DIR}/tools/cpp
    ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/include)

set(UC_EXTENSION_FILES
    src/v2/uc_v2_api.cpp src/v2/uc_v2_catalog.cpp src/v2/uc_v2_extension.cpp
    src/v2/uc_v2_scan.cpp src/v2/uc_v2_util.cpp)

# Deletion vectors of planned scans are roaring bitmaps
find_package(roaring CONFIG REQUIRED)

build_static_extension_capi_unstable(unity_catalog "" ${UC_EXTENSION_FILES})
target_include_directories(unity_catalog_extension PRIVATE ${UC_INCLUDE_DIRS})
target_link_libraries(unity_catalog_extension duckdb_cpp_api duckdb_yyjson
                      roaring::roaring)

set(UC_LOADABLE_FILES ${UC_EXTENSION_FILES}
                      ${DUCKDB_MODULE_BASE_DIR}/third_party/yyjson/yyjson.cpp)
if(EMSCRIPTEN OR WASM_LOADABLE_EXTENSIONS)
  build_loadable_extension_capi_unstable(
    unity_catalog "" ${UC_LOADABLE_FILES}
    ${DUCKDB_MODULE_BASE_DIR}/tools/cpp/duckdb_cpp.cpp)
else()
  build_loadable_extension_capi_unstable(unity_catalog "" ${UC_LOADABLE_FILES})
  target_link_libraries(unity_catalog_loadable_extension
                        duckdb_cpp_api_loadable)
endif()
target_compile_definitions(unity_catalog_loadable_extension
                           PRIVATE DUCKDB_CPP_API_LOADABLE)
target_include_directories(unity_catalog_loadable_extension
                           PRIVATE ${UC_INCLUDE_DIRS})
target_link_libraries(unity_catalog_loadable_extension roaring::roaring)

install(
  TARGETS unity_catalog_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
