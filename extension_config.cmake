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
    GIT_TAG 45ca40ac6529dad7e1bdef9ea1ca8af202e18cdb # v2-cpp-api-port 2026-12-21
    SUBMODULES extension-ci-tools
)
