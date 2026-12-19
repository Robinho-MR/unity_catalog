//===----------------------------------------------------------------------===//
//                         DuckDB
//
// uc_v2.hpp
//
// Unity Catalog on DuckDB's stable C++ API (tools/cpp/duckdb_cpp.hpp). The
// catalog lists schemas and tables over UC's REST API; each table forwards to
// a hidden Delta database the delta extension serves, attached on first use.
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb_cpp_extension.hpp"

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace uc_v2 {

using namespace duckdb::cxx;

//! How the catalog reaches UC: from the secret the ATTACH names, or the default one
struct UCCredentials {
	std::string endpoint;
	std::string token;
	//! Not a credential: the region of the S3 secrets made from vended credentials
	std::string aws_region;
};

struct UCColumn {
	std::string name;
	std::string type_text;
	//! Preferred over type_text when present
	std::string type_json;
	int64_t precision = 0;
	int64_t scale = 0;
	int64_t position = 0;
	bool is_partition_column = false;
};

struct UCTable {
	std::string table_id;
	std::string name;
	std::string catalog_name;
	std::string schema_name;
	std::string table_type;
	std::string data_source_format;
	std::string storage_location;
	std::vector<UCColumn> columns;
	std::unordered_map<std::string, std::string> properties;
};

struct UCSchema {
	std::string schema_name;
	std::string catalog_name;
};

//! Storage credentials UC vends: AWS key/secret/session token, a GCP bearer token, or an Azure SAS token
struct UCTableCredentials {
	std::string key_id;
	std::string secret;
	std::string session_token;
	std::string region;
	std::string bearer_token;
	std::string azure_sas_token;
	std::string azure_host;

	bool HasAws() const {
		return !key_id.empty() && !secret.empty();
	}
	bool HasGcp() const {
		return !bearer_token.empty();
	}
	bool HasAzure() const {
		return !azure_sas_token.empty();
	}
};

struct UCCommit {
	int64_t version = 0;
	int64_t timestamp = 0;
	std::string file_name;
	int64_t file_size = 0;
	int64_t file_modification_timestamp = 0;
};

struct UCCommitsResult {
	std::vector<UCCommit> commits;
	std::string table_uuid;
	std::string location;
	//! The newest version UC ratified, which may not be backfilled into _delta_log/ yet
	int64_t ratified_version = 0;
	std::string etag;
};

//! What UC allocates for a managed table being created (delta.yaml `DeltaStagingTableResponse`)
struct UCStagingTable {
	std::string table_id;
	std::string location;
	int64_t min_reader_version = 0;
	int64_t min_writer_version = 0;
	std::vector<std::string> reader_features;
	std::vector<std::string> writer_features;
	std::vector<std::pair<std::string, std::string>> required_properties;
	std::vector<std::pair<std::string, std::string>> suggested_properties;
};

//! A table as its version 0 committed it, for registering with UC (delta.yaml `DeltaCreateTableRequest`)
struct UCCommittedTable {
	std::string name;
	std::string location;
	//! The Delta schema, as the log spells it
	std::string schema_json;
	std::vector<std::string> partition_columns;
	int64_t min_reader_version = 0;
	int64_t min_writer_version = 0;
	std::vector<std::string> reader_features;
	std::vector<std::string> writer_features;
	std::vector<std::pair<std::string, std::string>> properties;
	int64_t last_commit_timestamp_ms = 0;
};

//===--------------------------------------------------------------------===//
// The REST API (uc_v2_api.cpp)
//===--------------------------------------------------------------------===//
namespace api {

//! GET /api/2.0/settings/types/default_namespace_ws/names/default
std::string GetDefaultSchema(Context &context, const UCCredentials &credentials);
//! GET /api/2.1/unity-catalog/schemas?catalog_name=..., following next_page_token
std::vector<UCSchema> GetSchemas(Context &context, const std::string &catalog, const UCCredentials &credentials);
//! GET /api/2.1/unity-catalog/tables?catalog_name=...&schema_name=..., following next_page_token
std::vector<UCTable> GetTables(Context &context, const std::string &catalog, const std::string &schema,
                               const UCCredentials &credentials);
//! GET /tables/{catalog}.{schema}.{table}: false on a 404
bool TableExists(Context &context, const std::string &catalog, const std::string &schema, const std::string &table,
                 const UCCredentials &credentials);
//! delta.yaml v1: GET .../delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}
UCCommitsResult LoadTable(Context &context, const std::string &catalog, const std::string &schema,
                          const std::string &table, const UCCredentials &credentials);
//! delta.yaml v1: POST .../delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}, an add-commit update with an
//! assert-etag requirement when `etag` is set, and a set-latest-backfilled-version update when `backfill_version`
//! is. Returns the new etag (empty if absent). A version conflict returns std::nullopt instead of throwing.
std::optional<std::string> UpdateTable(Context &context, const std::string &catalog, const std::string &schema,
                                       const std::string &table, const std::string &table_id, const std::string &etag,
                                       const UCCredentials &credentials, const UCCommit &commit,
                                       std::optional<int64_t> backfill_version);
//! delta.yaml v1: POST .../delta/v1/catalogs/{catalog}/schemas/{schema}/staging-tables. A taken name throws
//! `Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, "Table with name ... already exists!")`.
UCStagingTable CreateStagingTable(Context &context, const std::string &catalog, const std::string &schema,
                                  const std::string &table, const UCCredentials &credentials);
//! delta.yaml v1: POST .../delta/v1/catalogs/{catalog}/schemas/{schema}/tables, `table_type` MANAGED or EXTERNAL.
//! A taken name throws as CreateStagingTable does.
void CreateTable(Context &context, const std::string &catalog, const std::string &schema, const UCCommittedTable &table,
                 const std::string &table_type, const UCCredentials &credentials);
//! Temporary credentials for a table: delta/v1 credentials for a catalog-managed table, else
//! temporary-table-credentials keyed by table id
UCTableCredentials GetTableCredentials(Context &context, const std::string &catalog, const std::string &schema,
                                       const std::string &table, const std::string &table_id, bool catalog_managed,
                                       bool write, const UCCredentials &credentials);
//! delta.yaml v1: GET .../delta/v1/staging-tables/{table_id}/credentials (READ_WRITE)
UCTableCredentials GetStagingTableCredentials(Context &context, const std::string &table_id,
                                              const UCCredentials &credentials);
//! A Delta `schemaString` as the `columns` of a create-table request, which spells multi-word keys with dashes
std::string WireSchema(const std::string &schema_json);

} // namespace api

//===--------------------------------------------------------------------===//
// Utilities (uc_v2_util.cpp)
//===--------------------------------------------------------------------===//
std::string Lower(const std::string &text);
bool StartsWith(const std::string &text, const std::string &prefix);
//! A SQL string literal
std::string SqlString(const std::string &text);
//! A double-quoted SQL identifier
std::string SqlIdentifier(const std::string &text);
void UCLog(Context &context, LogLevel level, const std::string &message);

//! The DuckDB type, as SQL text for `Factory::ParseType`, of a column UC reports. Throws for a type this build
//! cannot read.
std::string ColumnType(const UCColumn &column);
//! Whether a reported column holds an interval at any depth
bool ColumnHasInterval(const UCColumn &column);

//! The scopes a vended secret carries for `location` (also the alternate ABFS authority spelling)
std::vector<std::string> VendedSecretScopes(const std::string &location);
//! Creates (or replaces) the temporary secret `name`, scoped to `location`, from vended credentials. When nothing
//! usable was vended, drops an earlier secret of that name instead.
void ApplyVendedCredentials(Context &context, const std::string &name, const std::string &location,
                            const UCTableCredentials &credentials, const std::string &aws_region);

//! One spelling per storage location: `file:` dropped from a local path, `.`/`..` resolved, separators collapsed
std::string NormalizeLocation(const std::string &location);
//! Copies the staged commit `src` to `dst` with an exclusive create. True when it copied, false when `dst` already
//! holds exactly that commit; throws otherwise.
bool CopyStagedCommitToDeltaLog(Context &context, const std::string &src, const std::string &dst);

//===--------------------------------------------------------------------===//
// The catalog (uc_v2_catalog.cpp)
//===--------------------------------------------------------------------===//
void RegisterCatalog(Extension &extension, Factory &factory);
//! FROM __uc_commit_staged(...): ratifies a staged commit of a table delta commits through this catalog
void RegisterCommitFunction(Extension &extension, Factory &factory);
//! uc_checkpoint / uc_force_checkpoint
void RegisterCheckpointFunctions(Extension &extension, Factory &factory);

} // namespace uc_v2
