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
    GIT_TAG 07267f5e10ac76a80933f423efa2f8615267d799 # v2-cpp-api-port 2026-12-19
    SUBMODULES extension-ci-tools
)
