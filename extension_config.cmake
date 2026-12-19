# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(unity_catalog
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)

# The stable C++ API port of delta, with PARENT_COMMIT (Robinho-MR/duckdb-delta#1).
# NOTE: replace with SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}/../delta for local dev
duckdb_extension_load(delta
    GIT_URL https://github.com/Robinho-MR/duckdb-delta
    GIT_TAG e64ebe48a845d940c64f7980b8ebc7ebe22cc2be # v2-cpp-api-port 2026-12-19
    SUBMODULES extension-ci-tools
)
