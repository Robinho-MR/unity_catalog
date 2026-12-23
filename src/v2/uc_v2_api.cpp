//===----------------------------------------------------------------------===//
// The Unity Catalog REST API: the listing endpoints of all.yaml, and the delta/v1
// endpoints of delta.yaml that catalog-managed tables commit through.
//===----------------------------------------------------------------------===//
#include "uc_v2.hpp"

#include "yyjson.hpp"

#include <cstdlib>

namespace uc_v2 {

using namespace duckdb_yyjson; // NOLINT

namespace {

//===--------------------------------------------------------------------===//
// JSON
//===--------------------------------------------------------------------===//
// Frees the document even when parsing it throws
struct JsonDocument {
	explicit JsonDocument(const std::string &json) : doc(yyjson_read(json.c_str(), json.size(), 0)) {
	}
	~JsonDocument() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	JsonDocument(const JsonDocument &) = delete;
	JsonDocument &operator=(const JsonDocument &) = delete;

	yyjson_val *Root() const {
		return yyjson_doc_get_root(doc);
	}

	yyjson_doc *doc;
};

//! A JSON string token, quotes included
std::string JsonQuote(const std::string &raw) {
	// Zeroed on purpose: yyjson_set_strn refuses a value whose tag already reads as an array or object,
	// so uninitialised stack leaves that container to be written in place of the string.
	yyjson_val val = {};
	if (!yyjson_set_strn(&val, raw.data(), raw.size())) {
		throw InvalidInputException("yyjson string encoding failed");
	}
	size_t encoded_len = 0;
	char *encoded = yyjson_val_write(&val, YYJSON_WRITE_NOFLAG, &encoded_len);
	if (!encoded) {
		throw InvalidInputException("yyjson string encoding failed");
	}
	std::string result(encoded, encoded_len);
	free(encoded);
	return result;
}

// Absent and JSON null are both "missing" for a required field. The spec declares no response property nullable,
// so a null in a required field is a non-conforming response.
yyjson_val *GetField(yyjson_val *obj, const char *field, bool required) {
	auto val = yyjson_obj_get(obj, field);
	if (val && !yyjson_is_null(val)) {
		return val;
	}
	if (required) {
		throw IOException(std::string("Invalid field found while parsing field: ") + field);
	}
	return nullptr;
}

std::string GetString(yyjson_val *obj, const char *field, bool required = true) {
	auto val = GetField(obj, field, required);
	if (!val) {
		return std::string();
	}
	if (!yyjson_is_str(val)) {
		throw IOException(std::string("Invalid field found while parsing field: ") + field);
	}
	return std::string(yyjson_get_str(val), yyjson_get_len(val));
}

int64_t GetInt(yyjson_val *obj, const char *field, bool required = true) {
	auto val = GetField(obj, field, required);
	if (!val) {
		return 0;
	}
	if (yyjson_is_int(val)) {
		return yyjson_get_sint(val);
	}
	if (yyjson_is_real(val)) {
		return static_cast<int64_t>(yyjson_get_real(val));
	}
	throw IOException(std::string("Invalid field found while parsing field: ") + field);
}

//! Reads the string values of a JSON object into pairs, in the order the server wrote them
std::vector<std::pair<std::string, std::string>> ReadStringMap(yyjson_val *obj) {
	std::vector<std::pair<std::string, std::string>> result;
	if (!obj || !yyjson_is_obj(obj)) {
		return result;
	}
	size_t idx, max;
	yyjson_val *key, *val;
	yyjson_obj_foreach(obj, idx, max, key, val) {
		if (yyjson_is_null(val)) {
			// UC has no opinion, which is not a property to set
			continue;
		}
		if (yyjson_is_str(val)) {
			result.emplace_back(yyjson_get_str(key), yyjson_get_str(val));
		} else if (yyjson_is_bool(val) || yyjson_is_num(val)) {
			// Delta keeps every property as a string; a server that sends `true` or `10` means its text
			size_t len = 0;
			char *text = yyjson_val_write(val, YYJSON_WRITE_NOFLAG, &len);
			if (!text) {
				throw InvalidInputException("yyjson property encoding failed");
			}
			result.emplace_back(yyjson_get_str(key), std::string(text, len));
			free(text);
		} else {
			throw InvalidInputException(std::string("Unity Catalog sent property \"") + yyjson_get_str(key) +
			                            "\" as a JSON object or array, which a Delta table property cannot hold");
		}
	}
	return result;
}

std::vector<std::string> ReadStringArray(yyjson_val *arr) {
	std::vector<std::string> result;
	if (!arr || !yyjson_is_arr(arr)) {
		return result;
	}
	size_t idx, max;
	yyjson_val *item;
	yyjson_arr_foreach(arr, idx, max, item) {
		if (yyjson_is_str(item)) {
			result.emplace_back(yyjson_get_str(item));
		}
	}
	return result;
}

std::string JsonStringArray(const std::vector<std::string> &values) {
	std::string result;
	for (auto &value : values) {
		result += (result.empty() ? "" : ", ") + JsonQuote(value);
	}
	return "[" + result + "]";
}

std::string JsonStringMap(const std::vector<std::pair<std::string, std::string>> &values) {
	std::string result;
	for (auto &value : values) {
		result += (result.empty() ? "" : ", ") + JsonQuote(value.first) + ": " + JsonQuote(value.second);
	}
	return "{" + result + "}";
}

//===--------------------------------------------------------------------===//
// HTTP
//===--------------------------------------------------------------------===//
const char *MethodName(HttpMethod method) {
	switch (method) {
	case HttpMethod::HTTP_POST:
		return "POST";
	case HttpMethod::HTTP_DELETE:
		return "DELETE";
	case HttpMethod::HTTP_PUT:
		return "PUT";
	case HttpMethod::HTTP_HEAD:
		return "HEAD";
	case HttpMethod::HTTP_PATCH:
		return "PATCH";
	case HttpMethod::HTTP_OPTIONS:
		return "OPTIONS";
	default:
		return "GET";
	}
}

std::string FailureMessage(HttpMethod method, const std::string &url, const HttpResponse &response) {
	auto status = std::to_string(response.status);
	auto what = response.error.empty()
	                ? "Request returned HTTP " + status + " for HTTP " + MethodName(method) + " to '" + url + "'"
	                : response.error;
	return "Request to '" + url + "' failed (HTTP " + status + "): " + what +
	       "\nResponse body: " + (response.body.empty() ? std::string("(empty)") : response.body);
}

HttpResponse SendOnce(Context &context, HttpMethod method, const std::string &url, const std::string &token,
                      const std::string &body) {
	// The built-in HTTP layer sends GET only: UC's writes POST, so they need httpfs
	if (method == HttpMethod::HTTP_GET) {
		context.GetInstanceRef().TryAutoloadExtension("httpfs");
	} else {
		context.AutoloadExtension("httpfs");
	}
	HttpRequest request;
	request.method = method;
	request.url = url;
	request.body = body;
	if (!token.empty()) {
		request.headers.emplace_back("Authorization", "Bearer " + token);
	}
	request.headers.emplace_back("Content-Type", "application/json");
	auto response = context.SendHttpRequest(request);
	if (response.status == 0) {
		throw IOException("Request to '" + url + "' failed: no response for HTTP " + MethodName(method) + " to '" +
		                  url + "'" + (response.error.empty() ? std::string() : ": " + response.error));
	}
	return response;
}

// Returns the full response (so callers can read the status), throwing on non-2xx. `tolerated` hands one failure
// status back as a response instead: the body then carries an error the caller acts on rather than reports, which
// only CheckError can tell apart.
HttpResponse Request(Context &context, const std::string &url, const std::string &token,
                     const std::string &body = std::string(), int32_t tolerated = 0) {
	auto method = body.empty() ? HttpMethod::HTTP_GET : HttpMethod::HTTP_POST;
	auto response = SendOnce(context, method, url, token, body);
	bool success = response.status >= 200 && response.status < 300;
	if (!success && (tolerated == 0 || response.status != tolerated)) {
		throw IOException(FailureMessage(method, url, response));
	}
	return response;
}

bool IsSuccess(const HttpResponse &response) {
	return response.status >= 200 && response.status < 300;
}

struct UCAPIError {
	std::string error_code;
	std::string message;

	bool HasError() const {
		return !error_code.empty();
	}
	//! Observed on OSS 0.5.1 as {"error": {"message": "Table already exists: t", "type":
	//! "AlreadyExistsException", "code": 409}}; the legacy all.yaml shape spells it in error_code.
	bool IsAlreadyExists() const {
		return error_code == "AlreadyExistsException" || error_code == "ALREADY_EXISTS" ||
		       error_code == "TABLE_ALREADY_EXISTS";
	}
	[[noreturn]] void ThrowError(const std::string &prefix) const {
		throw IOException(prefix + ". error_code: " + error_code + ", message: " + message);
	}
};

UCAPIError CheckError(yyjson_val *api_result) {
	// delta.yaml v1 format: {"error": {"message": "...", "type": "CommitVersionConflictException", "code": N}}
	auto *error_obj = yyjson_obj_get(api_result, "error");
	if (error_obj && yyjson_is_obj(error_obj)) {
		auto message = GetString(error_obj, "message", false);
		if (!message.empty()) {
			auto type = GetString(error_obj, "type", false);
			return UCAPIError {type.empty() ? "error" : type, message};
		}
	}
	// all.yaml legacy format: {"error_code": "...", "message": "..."}
	auto error_code = GetString(api_result, "error_code", false);
	if (!error_code.empty()) {
		auto message = GetString(api_result, "message", false);
		return UCAPIError {error_code, message.empty() ? "-" : message};
	}
	return UCAPIError();
}

//! The response document, its error thrown with `prefix`
yyjson_val *CheckedRoot(const JsonDocument &doc, const std::string &prefix) {
	auto *root = doc.Root();
	auto error = CheckError(root);
	if (error.HasError()) {
		error.ThrowError(prefix);
	}
	return root;
}

std::string TableName(const std::string &catalog, const std::string &schema, const std::string &table) {
	return catalog + "." + schema + "." + table;
}

std::string DeltaSchemaUrl(const UCCredentials &credentials, const std::string &catalog, const std::string &schema) {
	return credentials.endpoint + "/api/2.1/unity-catalog/delta/v1/catalogs/" + catalog + "/schemas/" + schema;
}

std::string OrNone(const std::string &text) {
	return text.empty() ? std::string("(none)") : text;
}

//! A create call refused a taken name: the one condition a caller acts on rather than reports, so it arrives as a
//! catalog error in DuckDB's wording instead of an HTTP failure
void ThrowIfCreateFailed(const std::string &url, const HttpResponse &response, const std::string &table,
                         const std::string &prefix) {
	JsonDocument doc(response.body);
	auto error = CheckError(doc.Root());
	if (error.HasError()) {
		if (error.IsAlreadyExists()) {
			throw Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, "Table with name \"" + table + "\" already exists!");
		}
		error.ThrowError(prefix);
	}
	if (!IsSuccess(response)) {
		// A 409 without UC's error body, e.g. from a proxy in front of it: report the status, not a missing field.
		throw IOException(FailureMessage(HttpMethod::HTTP_POST, url, response));
	}
}

//===--------------------------------------------------------------------===//
// Credentials
//===--------------------------------------------------------------------===//
//! The storage host of an Azure location: <host> in <scheme>://<container>@<host>/... and in
//! <scheme>://<host>/<container>/... (a host has a dot), else empty: az://<container>/... names no account.
std::string AzureHostOf(const std::string &location) {
	auto scheme_end = location.find("://");
	if (scheme_end == std::string::npos) {
		return std::string();
	}
	auto start = scheme_end + 3;
	auto slash = location.find('/', start);
	auto authority = location.substr(start, slash == std::string::npos ? std::string::npos : slash - start);
	auto at = authority.find('@');
	auto host = at == std::string::npos ? authority : authority.substr(at + 1);
	if (host.find('@') != std::string::npos || host.find('.') == std::string::npos) {
		return std::string();
	}
	return host;
}

//! The credentials in a storage credential's `config` map, as delta/v1 and Iceberg REST both vend them: `s3.*`,
//! `gcs.oauth2.token` (Iceberg REST) or `gcs.oauth-token` (delta/v1), `adls.sas-token.<host>` (Iceberg REST) or
//! `azure.sas-token` (delta/v1), and `client.region`. Of several Azure hosts, the one in `prefix` is taken.
UCTableCredentials ConfigCredentials(const std::map<std::string, std::string> &config, const std::string &prefix) {
	auto get = [&config](const std::string &key) {
		auto it = config.find(key);
		return it != config.end() ? it->second : std::string();
	};
	UCTableCredentials result;
	result.key_id = get("s3.access-key-id");
	result.secret = get("s3.secret-access-key");
	result.session_token = get("s3.session-token");
	result.region = get("client.region");
	result.bearer_token = get("gcs.oauth2.token");
	if (result.bearer_token.empty()) {
		result.bearer_token = get("gcs.oauth-token");
	}
	// Iceberg REST names the host in the key, adls.sas-token.<account>.dfs.core.windows.net; take the host of the
	// prefix if it is there, else the first in key order, so the choice does not depend on the map's.
	const std::string adls_sas_token = "adls.sas-token.";
	std::map<std::string, std::string> sas_by_host;
	for (auto &entry : config) {
		if (StartsWith(entry.first, adls_sas_token) && entry.first.size() > adls_sas_token.size() &&
		    !entry.second.empty()) {
			sas_by_host.emplace(Lower(entry.first.substr(adls_sas_token.size())), entry.second);
		}
	}
	if (!sas_by_host.empty()) {
		auto it = sas_by_host.find(Lower(AzureHostOf(prefix)));
		if (it == sas_by_host.end()) {
			it = sas_by_host.begin();
		}
		result.azure_host = it->first;
		result.azure_sas_token = it->second;
	} else {
		// delta/v1 spells it without a host; the location supplies it
		result.azure_sas_token = get("azure.sas-token");
	}
	return result;
}

//! The credentials of a delta.yaml `DeltaCredentialsResponse`. First entry only; matching the longest prefix is a
//! TODO shared with the table-credentials path.
UCTableCredentials ReadStorageCredentials(yyjson_val *root) {
	auto *creds_arr = yyjson_obj_get(root, "storage-credentials");
	if (!creds_arr || !yyjson_is_arr(creds_arr) || yyjson_arr_size(creds_arr) == 0) {
		return UCTableCredentials();
	}
	auto *first = yyjson_arr_get_first(creds_arr);
	auto *cfg = yyjson_obj_get(first, "config");
	if (!cfg || !yyjson_is_obj(cfg)) {
		return UCTableCredentials();
	}
	// The same cloud-prefixed keys as an Iceberg REST storage credential, though not all spelled the same:
	// one reader takes both. The keys of the other clouds arrive as null.
	std::map<std::string, std::string> config;
	size_t idx, max;
	yyjson_val *key, *val;
	yyjson_obj_foreach(cfg, idx, max, key, val) {
		auto k = yyjson_get_str(key);
		auto v = yyjson_get_str(val);
		if (k && v) {
			config.emplace(k, v);
		}
	}
	return ConfigCredentials(config, GetString(first, "prefix", false));
}

//! The credentials of a temporary-table-credentials response: one object per cloud, at most one of them present.
UCTableCredentials ReadTemporaryCredentials(yyjson_val *root) {
	UCTableCredentials result;
	auto *aws = yyjson_obj_get(root, "aws_temp_credentials");
	if (aws && yyjson_is_obj(aws)) {
		result.key_id = GetString(aws, "access_key_id", false);
		result.secret = GetString(aws, "secret_access_key", false);
		result.session_token = GetString(aws, "session_token", false);
	}
	auto *gcp = yyjson_obj_get(root, "gcp_oauth_token");
	if (gcp && yyjson_is_obj(gcp)) {
		result.bearer_token = GetString(gcp, "oauth_token", false);
	}
	auto *azure = yyjson_obj_get(root, "azure_user_delegation_sas");
	if (azure && yyjson_is_obj(azure)) {
		result.azure_sas_token = GetString(azure, "sas_token", false);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Schemas as UC's API spells them
//===--------------------------------------------------------------------===//
//! The wire name for a Delta schema key. UC's API spells multi-word keys with dashes, and a schema's
//! only multi-word keys are the parameters of `array` and `map` (`delta.yaml`:
//! `DeltaArrayType`/`DeltaMapType`) -- field names, `nullable` and `metadata` are single words and
//! already match. The server drops keys it does not recognize before checking that the ones it
//! requires are present, so a camelCase schema is rejected for a type it did send.
const char *WireSchemaKey(const char *key) {
	static constexpr const char *RENAMED[][2] = {{"elementType", "element-type"},
	                                             {"containsNull", "contains-null"},
	                                             {"keyType", "key-type"},
	                                             {"valueType", "value-type"},
	                                             {"valueContainsNull", "value-contains-null"}};
	for (auto &entry : RENAMED) {
		if (std::string(key) == entry[0]) {
			return entry[1];
		}
	}
	return key;
}

yyjson_mut_val *WireSchemaCopy(yyjson_mut_doc *doc, yyjson_val *value) {
	if (yyjson_is_obj(value)) {
		auto *result = yyjson_mut_obj(doc);
		size_t idx, max;
		yyjson_val *key, *child;
		yyjson_obj_foreach(value, idx, max, key, child) {
			auto *wire_key = yyjson_mut_strcpy(doc, WireSchemaKey(yyjson_get_str(key)));
			yyjson_mut_obj_put(result, wire_key, WireSchemaCopy(doc, child));
		}
		return result;
	}
	if (yyjson_is_arr(value)) {
		auto *result = yyjson_mut_arr(doc);
		size_t idx, max;
		yyjson_val *item;
		yyjson_arr_foreach(value, idx, max, item) {
			yyjson_mut_arr_add_val(result, WireSchemaCopy(doc, item));
		}
		return result;
	}
	return yyjson_val_mut_copy(doc, value);
}

UCColumn ParseColumn(yyjson_val *column_def) {
	UCColumn result;
	result.name = GetString(column_def, "name");
	result.type_text = GetString(column_def, "type_text");
	result.type_json = GetString(column_def, "type_json", false);
	// type_precision/type_scale are OPTIONAL in the UC /tables ColumnInfo: Delta-Spark-created
	// tables report them as JSON null (only DECIMAL columns carry a real value), and a null/absent
	// value must coerce to 0, not throw: else any listing fails as soon as such a column is present.
	result.precision = GetInt(column_def, "type_precision", false);
	result.scale = GetInt(column_def, "type_scale", false);
	result.position = GetInt(column_def, "position");
	// Present on partition columns only
	auto *partition_index = yyjson_obj_get(column_def, "partition_index");
	result.is_partition_column = partition_index && yyjson_is_num(partition_index);
	return result;
}

} // namespace

namespace api {

std::string GetDefaultSchema(Context &context, const UCCredentials &credentials) {
	UCLog(context, LogLevel::LOG_DEBUG, "api.GetDefaultSchema endpoint=" + credentials.endpoint);
	auto url = credentials.endpoint + "/api/2.0/settings/types/default_namespace_ws/names/default";
	JsonDocument doc(Request(context, url, credentials.token).body);
	auto *root = CheckedRoot(doc, "Failed to get default schema of the catalog");
	auto setting_name = GetString(root, "setting_name", false);
	if (setting_name.empty()) {
		throw InvalidInputException("Failed to get default schema of the catalog, API response is invalid!");
	}
	return setting_name;
}

std::vector<UCSchema> GetSchemas(Context &context, const std::string &catalog, const UCCredentials &credentials) {
	std::vector<UCSchema> result;
	UCLog(context, LogLevel::LOG_DEBUG, "api.GetSchemas catalog=" + catalog);
	std::string page_token;
	do {
		auto url = credentials.endpoint + "/api/2.1/unity-catalog/schemas?catalog_name=" + catalog;
		if (!page_token.empty()) {
			url += "&page_token=" + page_token;
		}
		JsonDocument doc(Request(context, url, credentials.token).body);
		auto *root = doc.Root();
		auto *schemas = yyjson_obj_get(root, "schemas");
		if (schemas && yyjson_is_arr(schemas)) {
			size_t idx, max;
			yyjson_val *schema;
			yyjson_arr_foreach(schemas, idx, max, schema) {
				UCSchema schema_result;
				schema_result.schema_name = GetString(schema, "name", false);
				schema_result.catalog_name = catalog;
				result.push_back(std::move(schema_result));
			}
		}
		page_token = GetString(root, "next_page_token", false);
	} while (!page_token.empty());
	UCLog(context, LogLevel::LOG_DEBUG,
	      "api.GetSchemas catalog=" + catalog + " -> schemas=" + std::to_string(result.size()));
	return result;
}

std::vector<UCTable> GetTables(Context &context, const std::string &catalog, const std::string &schema,
                               const UCCredentials &credentials) {
	std::vector<UCTable> result;
	UCLog(context, LogLevel::LOG_DEBUG, "api.GetTables catalog=" + catalog + " schema=" + schema);
	std::string page_token;
	do {
		auto url =
		    credentials.endpoint + "/api/2.1/unity-catalog/tables?catalog_name=" + catalog + "&schema_name=" + schema;
		if (!page_token.empty()) {
			url += "&page_token=" + page_token;
		}
		JsonDocument doc(Request(context, url, credentials.token).body);
		auto *root = doc.Root();
		auto *tables = yyjson_obj_get(root, "tables");
		if (tables && yyjson_is_arr(tables)) {
			size_t idx, max;
			yyjson_val *table;
			yyjson_arr_foreach(tables, idx, max, table) {
				UCTable table_result;
				table_result.catalog_name = catalog;
				table_result.schema_name = schema;
				table_result.name = GetString(table, "name");
				table_result.table_type = GetString(table, "table_type");
				table_result.data_source_format = GetString(table, "data_source_format", false);
				table_result.storage_location = GetString(table, "storage_location", false);
				table_result.table_id = GetString(table, "table_id");

				auto *columns = yyjson_obj_get(table, "columns");
				if (columns && yyjson_is_arr(columns)) {
					size_t col_idx, col_max;
					yyjson_val *col;
					yyjson_arr_foreach(columns, col_idx, col_max, col) {
						table_result.columns.push_back(ParseColumn(col));
					}
				}
				// Optional: a table without properties may omit the key
				auto *properties = yyjson_obj_get(table, "properties");
				if (properties && yyjson_is_obj(properties)) {
					size_t prop_idx, prop_max;
					yyjson_val *key, *val;
					yyjson_obj_foreach(properties, prop_idx, prop_max, key, val) {
						auto val_cstr = yyjson_get_str(val);
						if (val_cstr) {
							table_result.properties[yyjson_get_str(key)] = val_cstr;
						}
					}
				}
				result.push_back(std::move(table_result));
			}
		}
		page_token = GetString(root, "next_page_token", false);
	} while (!page_token.empty());
	UCLog(context, LogLevel::LOG_DEBUG,
	      "api.GetTables catalog=" + catalog + " schema=" + schema + " -> tables=" + std::to_string(result.size()));
	return result;
}

bool TableExists(Context &context, const std::string &catalog, const std::string &schema, const std::string &table,
                 const UCCredentials &credentials) {
	auto url = credentials.endpoint + "/api/2.1/unity-catalog/tables/" + TableName(catalog, schema, table);
	UCLog(context, LogLevel::LOG_DEBUG, "api.TableExists " + TableName(catalog, schema, table));
	auto response = Request(context, url, credentials.token, std::string(), 404);
	if (response.status == 404) {
		return false;
	}
	// A table's info carries its name; a server that answers an unknown name with something else has no table there
	JsonDocument doc(response.body);
	auto *root = doc.Root();
	auto *found = root && yyjson_is_obj(root) ? yyjson_obj_get(root, "name") : nullptr;
	return found && yyjson_is_str(found);
}

UCCommitsResult LoadTable(Context &context, const std::string &catalog, const std::string &schema,
                          const std::string &table, const UCCredentials &credentials) {
	UCCommitsResult result;
	auto name = TableName(catalog, schema, table);
	auto url = DeltaSchemaUrl(credentials, catalog, schema) + "/tables/" + table;
	UCLog(context, LogLevel::LOG_DEBUG, "api.LoadTable " + name);
	JsonDocument doc(Request(context, url, credentials.token).body);
	auto *root = CheckedRoot(doc, "Failed to load table " + name);

	auto *metadata = yyjson_obj_get(root, "metadata");
	if (metadata && yyjson_is_obj(metadata)) {
		result.etag = GetString(metadata, "etag", false);
		result.table_uuid = GetString(metadata, "table-uuid", false);
		result.location = GetString(metadata, "location", false);
	}

	// `latest-table-version` is optional per spec but gates which staged commits are visible
	// (max_catalog_version), so a default of 0 would hide them all. Fall back to the highest
	// commit version: when present it equals that anyway (it's the latest ratified version).
	bool ltv_present = GetField(root, "latest-table-version", false) != nullptr;
	int64_t server_ltv = GetInt(root, "latest-table-version", false);

	int64_t max_commit_version = 0;
	auto *commits = yyjson_obj_get(root, "commits");
	if (commits && yyjson_is_arr(commits)) {
		size_t idx, max;
		yyjson_val *commit;
		yyjson_arr_foreach(commits, idx, max, commit) {
			UCCommit c;
			c.version = GetInt(commit, "version");
			c.timestamp = GetInt(commit, "timestamp");
			c.file_name = GetString(commit, "file-name");
			c.file_size = GetInt(commit, "file-size");
			c.file_modification_timestamp = GetInt(commit, "file-modification-timestamp");
			if (c.version > max_commit_version) {
				max_commit_version = c.version;
			}
			result.commits.push_back(std::move(c));
		}
	}

	// When the server reports a latest version alongside backfillable commits, it must equal the highest commit.
	// Should it exceed the highest commit anyway, take the server's value.
	result.ratified_version = server_ltv > max_commit_version ? server_ltv : max_commit_version;
	if (!ltv_present && !result.commits.empty()) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "api.LoadTable " + name + " -> incoherent response: " + std::to_string(result.commits.size()) +
		          " commit(s) but no latest-table-version; using max commit version " +
		          std::to_string(result.ratified_version) + " as max_catalog_version");
	}
	UCLog(context, LogLevel::LOG_DEBUG,
	      "api.LoadTable " + name + " -> etag=" + OrNone(result.etag) + " commits=" +
	          std::to_string(result.commits.size()) + " ratified_version=" + std::to_string(result.ratified_version));
	return result;
}

std::optional<std::string> UpdateTable(Context &context, const std::string &catalog, const std::string &schema,
                                       const std::string &table, const std::string &table_id, const std::string &etag,
                                       const UCCredentials &credentials, const UCCommit &commit,
                                       std::optional<int64_t> backfill_version) {
	auto name = TableName(catalog, schema, table);
	std::string requirements = R"({"type": "assert-table-uuid", "uuid": )" + JsonQuote(table_id) + "}";
	if (!etag.empty()) {
		requirements += R"(, {"type": "assert-etag", "etag": )" + JsonQuote(etag) + "}";
	}
	std::string updates = R"({"action": "add-commit", "commit": {"version": )" + std::to_string(commit.version) +
	                      R"(, "timestamp": )" + std::to_string(commit.timestamp) + R"(, "file-name": )" +
	                      JsonQuote(commit.file_name) + R"(, "file-size": )" + std::to_string(commit.file_size) +
	                      R"(, "file-modification-timestamp": )" + std::to_string(commit.file_modification_timestamp) +
	                      "}}";
	if (backfill_version) {
		updates += R"(, {"action": "set-latest-backfilled-version", "latest-published-version": )" +
		           std::to_string(*backfill_version) + "}";
	}
	auto body = R"({"requirements": [)" + requirements + R"(], "updates": [)" + updates + "]}";
	// XXX: hard-coded delta v1 protocol; protocol negotiation via GET /delta/v1/config not yet implemented
	auto url = DeltaSchemaUrl(credentials, catalog, schema) + "/tables/" + table;
	UCLog(context, LogLevel::LOG_DEBUG,
	      "api.UpdateTable " + name + " version=" + std::to_string(commit.version) + " table_id=" + OrNone(table_id) +
	          " etag=" + OrNone(etag) +
	          " backfill_version=" + (backfill_version ? std::to_string(*backfill_version) : std::string("(none)")));
	// A lost race comes back as a 409 with a CommitVersionConflictException: the caller retries, so it is not thrown
	auto response = Request(context, url, credentials.token, body, 409);

	JsonDocument doc(response.body);
	auto *root = doc.Root();
	auto error = CheckError(root);
	if (response.status == 409 || error.error_code == "CommitVersionConflictException") {
		UCLog(context, LogLevel::LOG_DEBUG,
		      "api.UpdateTable " + name + " -> version conflict: " + OrNone(error.message));
		return std::nullopt;
	}
	if (error.HasError()) {
		error.ThrowError("Failed to commit to " + name);
	}
	std::string new_etag;
	auto *metadata = yyjson_obj_get(root, "metadata");
	if (metadata && yyjson_is_obj(metadata)) {
		new_etag = GetString(metadata, "etag", false);
	}
	UCLog(context, LogLevel::LOG_DEBUG, "api.UpdateTable " + name + " -> new_etag=" + OrNone(new_etag));
	return new_etag;
}

UCStagingTable CreateStagingTable(Context &context, const std::string &catalog, const std::string &schema,
                                  const std::string &table, const UCCredentials &credentials) {
	auto name = TableName(catalog, schema, table);
	auto url = DeltaSchemaUrl(credentials, catalog, schema) + "/staging-tables";
	auto body = R"({"name": )" + JsonQuote(table) + "}";
	UCLog(context, LogLevel::LOG_DEBUG, "api.CreateStagingTable " + name);
	// A taken name comes back as a 409, and CREATE IF NOT EXISTS treats that as a no-op, so the body
	// is parsed instead of thrown.
	auto response = Request(context, url, credentials.token, body, 409);
	ThrowIfCreateFailed(url, response, table, "Failed to stage table " + name);

	JsonDocument doc(response.body);
	auto *root = doc.Root();
	UCStagingTable result;
	result.table_id = GetString(root, "table-id");
	result.location = GetString(root, "location");
	auto *protocol = yyjson_obj_get(root, "required-protocol");
	if (protocol && yyjson_is_obj(protocol)) {
		result.min_reader_version = GetInt(protocol, "min-reader-version", false);
		result.min_writer_version = GetInt(protocol, "min-writer-version", false);
		result.reader_features = ReadStringArray(yyjson_obj_get(protocol, "reader-features"));
		result.writer_features = ReadStringArray(yyjson_obj_get(protocol, "writer-features"));
	}
	result.required_properties = ReadStringMap(yyjson_obj_get(root, "required-properties"));
	result.suggested_properties = ReadStringMap(yyjson_obj_get(root, "suggested-properties"));
	return result;
}

std::string CreateTable(Context &context, const std::string &catalog, const std::string &schema,
                        const UCCommittedTable &table, const std::string &table_type,
                        const UCCredentials &credentials) {
	auto name = TableName(catalog, schema, table.name);
	auto url = DeltaSchemaUrl(credentials, catalog, schema) + "/tables";
	auto body = R"({"name": )" + JsonQuote(table.name) + R"(, "location": )" + JsonQuote(table.location) +
	            R"(, "table-type": )" + JsonQuote(table_type) + R"(, "columns": )" + WireSchema(table.schema_json) +
	            R"(, "partition-columns": )" + JsonStringArray(table.partition_columns) +
	            R"(, "protocol": {"min-reader-version": )" + std::to_string(table.min_reader_version) +
	            R"(, "min-writer-version": )" + std::to_string(table.min_writer_version) + R"(, "reader-features": )" +
	            JsonStringArray(table.reader_features) + R"(, "writer-features": )" +
	            JsonStringArray(table.writer_features) + R"(}, "properties": )" + JsonStringMap(table.properties) +
	            R"(, "last-commit-timestamp-ms": )" + std::to_string(table.last_commit_timestamp_ms) + "}";
	UCLog(context, LogLevel::LOG_DEBUG, "api.CreateTable " + name + " " + table_type);
	// An external table has no staging call to find its name taken, so the 409 comes from here.
	auto response = Request(context, url, credentials.token, body, 409);
	ThrowIfCreateFailed(url, response, table.name, "Failed to create table " + name);
	JsonDocument doc(response.body);
	auto *metadata = doc.doc ? yyjson_obj_get(doc.Root(), "metadata") : nullptr;
	return metadata && yyjson_is_obj(metadata) ? GetString(metadata, "table-uuid", false) : std::string();
}

HttpResponse Send(Context &context, HttpMethod method, const std::string &url, const std::string &token,
                  const std::string &body) {
	auto response = SendOnce(context, method, url, token, body);
	if (response.status < 200 || response.status >= 300) {
		throw IOException(FailureMessage(method, url, response));
	}
	return response;
}

UCTableCredentials CredentialsFromConfig(const std::map<std::string, std::string> &config, const std::string &prefix) {
	return ConfigCredentials(config, prefix);
}

UCTableCredentials GetTableCredentials(Context &context, const std::string &catalog, const std::string &schema,
                                       const std::string &table, const std::string &table_id, bool catalog_managed,
                                       bool write, const UCCredentials &credentials) {
	auto name = TableName(catalog, schema, table);
	std::string operation = write ? "READ_WRITE" : "READ";
	auto prefix = "Failed to get table credentials for " + name;
	if (!catalog_managed) {
		// EXTERNAL / plain Delta: the /delta/v1 credentials endpoint rejects these (HTTP 400, 5116).
		// Use the temporary-table-credentials endpoint, keyed by table_id.
		auto url = credentials.endpoint + "/api/2.1/unity-catalog/temporary-table-credentials";
		auto body = R"({"table_id": )" + JsonQuote(table_id) + R"(, "operation": ")" + operation + "\"}";
		UCLog(context, LogLevel::LOG_DEBUG,
		      "api.GetTableCredentials " + name + " op=" + operation + " managed=0 table_id=" + table_id);
		JsonDocument doc(Request(context, url, credentials.token, body).body);
		return ReadTemporaryCredentials(CheckedRoot(doc, prefix));
	}
	// Managed (catalog-managed) Delta: delta.yaml v1 credentials endpoint.
	auto url =
	    DeltaSchemaUrl(credentials, catalog, schema) + "/tables/" + table + "/credentials?operation=" + operation;
	UCLog(context, LogLevel::LOG_DEBUG, "api.GetTableCredentials " + name + " op=" + operation + " managed=1");
	JsonDocument doc(Request(context, url, credentials.token).body);
	return ReadStorageCredentials(CheckedRoot(doc, prefix));
}

UCTableCredentials GetStagingTableCredentials(Context &context, const std::string &table_id,
                                              const UCCredentials &credentials) {
	auto url = credentials.endpoint + "/api/2.1/unity-catalog/delta/v1/staging-tables/" + table_id + "/credentials";
	UCLog(context, LogLevel::LOG_DEBUG, "api.GetStagingTableCredentials table_id=" + table_id);
	JsonDocument doc(Request(context, url, credentials.token).body);
	return ReadStorageCredentials(CheckedRoot(doc, "Failed to get credentials for staging table " + table_id));
}

std::string WireSchema(const std::string &schema_json) {
	JsonDocument parsed(schema_json);
	if (!parsed.doc) {
		throw InvalidInputException("could not parse the table schema written to the Delta log");
	}
	auto *doc = yyjson_mut_doc_new(nullptr);
	if (!doc) {
		throw InvalidInputException("yyjson document allocation failed");
	}
	yyjson_mut_doc_set_root(doc, WireSchemaCopy(doc, parsed.Root()));
	size_t len = 0;
	char *written = yyjson_mut_write(doc, YYJSON_WRITE_NOFLAG, &len);
	yyjson_mut_doc_free(doc);
	if (!written) {
		throw InvalidInputException("yyjson schema encoding failed");
	}
	std::string result(written, len);
	free(written);
	return result;
}

} // namespace api

} // namespace uc_v2
