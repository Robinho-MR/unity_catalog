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
    GIT_TAG 881a15c57102617c42accc345495cdcc294714d4 # v2-cpp-api-port 2026-12-21
    SUBMODULES extension-ci-tools
)
