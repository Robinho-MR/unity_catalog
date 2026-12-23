#include "uc_v2.hpp"

#include "yyjson.hpp"

#include <cctype>

namespace uc_v2 {

using namespace duckdb_yyjson; // NOLINT

std::string Lower(const std::string &text) {
	std::string result = text;
	for (auto &c : result) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return result;
}

bool StartsWith(const std::string &text, const std::string &prefix) {
	return text.size() >= prefix.size() && text.compare(0, prefix.size(), prefix) == 0;
}

static std::string Quote(const std::string &text, char quote) {
	std::string result(1, quote);
	for (auto c : text) {
		result += c;
		if (c == quote) {
			result += c;
		}
	}
	return result + quote;
}

std::string SqlString(const std::string &text) {
	return Quote(text, '\'');
}

std::string SqlIdentifier(const std::string &text) {
	return Quote(text, '"');
}

void UCLog(Context &context, LogLevel level, const std::string &message) {
	context.Log(level, message, "unity_catalog");
}

//===--------------------------------------------------------------------===//
// Column types
//===--------------------------------------------------------------------===//
namespace {

// Spark's two interval types, each with a start and an optional end field: year-month (`year`, `month`) and
// day-time (`day`, `hour`, `minute`, `second`). The Delta protocol defines neither; Databricks creates them with a
// plain CREATE TABLE, open-source Spark only with spark.databricks.delta.schema.typeCheck.enabled=false. duckdb-delta
// reads them as INTERVAL under an alias that keeps the kind apart (its DeltaInterval), and registers the casts and
// operators for the alias; the names here must match its YEAR_MONTH_NAME / DAY_TIME_NAME.
constexpr const char *DELTA_INTERVAL_YEAR_MONTH = "INTERVAL_YEAR_MONTH";
constexpr const char *DELTA_INTERVAL_DAY_TIME = "INTERVAL_DAY_TIME";

//! The type a Spark interval type name reads as through duckdb-delta, or empty for any other name
std::string IntervalFromDeltaName(const std::string &name) {
	static constexpr const char *YEAR_MONTH[] = {"year", "month"};
	static constexpr const char *DAY_TIME[] = {"day", "hour", "minute", "second"};
	if (!StartsWith(name, "interval ")) {
		return std::string();
	}
	auto fields = name.substr(9);
	std::string start = fields;
	std::string end = fields;
	auto to = fields.find(" to ");
	if (to != std::string::npos) {
		start = fields.substr(0, to);
		end = fields.substr(to + 4);
	}
	auto index_of = [](const std::string &field, const char *const *units, idx_t count) -> int64_t {
		for (idx_t i = 0; i < count; i++) {
			if (field == units[i]) {
				return static_cast<int64_t>(i);
			}
		}
		return -1;
	};
	// `interval month to year` names no type; neither does a start equal to its end, spelled out
	auto valid = [&](const char *const *units, idx_t count) {
		auto from = index_of(start, units, count);
		auto until = index_of(end, units, count);
		return from >= 0 && until >= 0 && (to == std::string::npos ? from == until : from < until);
	};
	if (valid(YEAR_MONTH, 2)) {
		return DELTA_INTERVAL_YEAR_MONTH;
	}
	if (valid(DAY_TIME, 4)) {
		return DELTA_INTERVAL_DAY_TIME;
	}
	return std::string();
}

bool IsDigits(const std::string &text) {
	if (text.empty() || text.size() > 3) {
		return false;
	}
	for (auto c : text) {
		if (!std::isdigit(static_cast<unsigned char>(c))) {
			return false;
		}
	}
	return true;
}

//! `decimal(p,s)` as DECIMAL(p,s), or empty when malformed
std::string DecimalFromName(const std::string &name) {
	auto spec_end = name.find(')');
	auto sep = name.find(',');
	if (spec_end == std::string::npos || sep == std::string::npos || sep > spec_end) {
		return std::string();
	}
	auto precision = name.substr(8, sep - 8);
	auto scale = name.substr(sep + 1, spec_end - sep - 1);
	if (!IsDigits(precision) || !IsDigits(scale)) {
		return std::string();
	}
	return "DECIMAL(" + precision + "," + scale + ")";
}

//! The primitives both spellings share
std::string CommonPrimitive(const std::string &name, bool &has_interval) {
	auto interval = IntervalFromDeltaName(name);
	if (!interval.empty()) {
		has_interval = true;
		return interval;
	}
	if (name == "string") {
		return "VARCHAR";
	} else if (name == "long") {
		return "BIGINT";
	} else if (name == "short") {
		return "SMALLINT";
	} else if (name == "byte") {
		return "TINYINT";
	} else if (name == "float") {
		return "FLOAT";
	} else if (name == "double") {
		return "DOUBLE";
	} else if (name == "boolean") {
		return "BOOLEAN";
	} else if (name == "binary") {
		return "BLOB";
	} else if (name == "date") {
		return "DATE";
	} else if (name == "timestamp") {
		// UC's naming inverts DuckDB's: its `timestamp` is the zoned type.
		return "TIMESTAMP WITH TIME ZONE";
	} else if (name == "timestamp_ntz") {
		return "TIMESTAMP";
	} else if (name == "variant") {
		return "VARIANT";
	} else if (name == "void") {
		// TODO: This seems to be the closest match
		return "\"NULL\"";
	}
	return std::string();
}

//===--------------------------------------------------------------------===//
// Types from the catalog's Delta StructField JSON
//===--------------------------------------------------------------------===//
//
// The same StructField JSON the Delta log carries, so nothing has to be split on separators that
// also occur inside a type (`decimal(10,2)`, a struct's children).

struct JsonDocument {
	explicit JsonDocument(const std::string &text) : doc(yyjson_read(text.c_str(), text.size(), 0)) {
	}
	~JsonDocument() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	JsonDocument(const JsonDocument &) = delete;
	JsonDocument &operator=(const JsonDocument &) = delete;

	yyjson_doc *doc;
};

const char *ObjectString(yyjson_val *obj, const char *field) {
	auto *val = yyjson_obj_get(obj, field);
	if (!val || !yyjson_is_str(val)) {
		return nullptr;
	}
	return yyjson_get_str(val);
}

yyjson_val *ObjectField(yyjson_val *obj, const char *field) {
	auto *val = yyjson_obj_get(obj, field);
	if (!val) {
		throw NotImplementedException(std::string("Unity Catalog type JSON is missing the '") + field + "' field");
	}
	return val;
}

// Delta's primitive names, not the SQL text spellings TypeFromText takes.
std::string PrimitiveFromDeltaName(const std::string &name, bool &has_interval) {
	auto result = CommonPrimitive(name, has_interval);
	if (!result.empty()) {
		return result;
	}
	if (name == "integer") {
		return "INTEGER";
	}
	if (name.find("decimal(") == 0) {
		result = DecimalFromName(name);
		if (result.empty()) {
			throw NotImplementedException("Malformed decimal in Unity Catalog type JSON: '" + name + "'");
		}
		return result;
	}
	throw NotImplementedException("Unsupported type '" + name + "' in Unity Catalog type JSON");
}

std::string TypeFromJsonValue(yyjson_val *type_val, bool &has_interval) {
	if (yyjson_is_str(type_val)) {
		return PrimitiveFromDeltaName(yyjson_get_str(type_val), has_interval);
	}
	if (!yyjson_is_obj(type_val)) {
		throw NotImplementedException("Unity Catalog type JSON is neither a type name nor a type object");
	}
	auto *kind = ObjectString(type_val, "type");
	if (!kind) {
		throw NotImplementedException("Unity Catalog type JSON object has no 'type'");
	}
	std::string kind_str = kind;
	if (kind_str == "struct") {
		std::string result;
		size_t idx, max;
		yyjson_val *field;
		auto *fields = ObjectField(type_val, "fields");
		yyjson_arr_foreach(fields, idx, max, field) {
			auto *name = ObjectString(field, "name");
			if (!name) {
				throw NotImplementedException("Unity Catalog type JSON has a struct field without a name");
			}
			result += (result.empty() ? "" : ", ") + SqlIdentifier(name) + " " +
			          TypeFromJsonValue(ObjectField(field, "type"), has_interval);
		}
		if (result.empty()) {
			throw NotImplementedException("Unity Catalog type JSON has a struct with no fields");
		}
		return "STRUCT(" + result + ")";
	} else if (kind_str == "array") {
		return TypeFromJsonValue(ObjectField(type_val, "elementType"), has_interval) + "[]";
	} else if (kind_str == "map") {
		auto key = TypeFromJsonValue(ObjectField(type_val, "keyType"), has_interval);
		return "MAP(" + key + ", " + TypeFromJsonValue(ObjectField(type_val, "valueType"), has_interval) + ")";
	}
	throw NotImplementedException("Unsupported nested type '" + kind_str + "' in Unity Catalog type JSON");
}

std::string TypeFromJson(const std::string &type_json, bool &has_interval) {
	JsonDocument doc(type_json);
	if (!doc.doc) {
		throw NotImplementedException("Unity Catalog returned unreadable type JSON: '" + type_json + "'");
	}
	return TypeFromJsonValue(ObjectField(yyjson_doc_get_root(doc.doc), "type"), has_interval);
}

//===--------------------------------------------------------------------===//
// Types from the catalog's type text
//===--------------------------------------------------------------------===//

// The next top-level ',' in a map/struct child list, or `type_end`. A ',' inside <> or () belongs to a
// child type: without the paren case a `decimal(p,s)` child splits on its own comma.
size_t FindChildSeparator(const std::string &type_text, size_t cur, size_t type_end) {
	int nested_opens = 0;
	size_t pos = cur;
	while (pos < type_end && (type_text[pos] != ',' || nested_opens > 0)) {
		char c = type_text[pos];
		if (c == '<' || c == '(') {
			nested_opens++;
		} else if (c == '>' || c == ')') {
			nested_opens--;
		}
		pos++;
	}
	return pos;
}

//! The children of `map<...>` or `struct<...>`, whose list starts at `start`
std::vector<std::string> SplitChildren(const std::string &type_text, size_t start, size_t type_end) {
	std::vector<std::string> children;
	size_t cur = start;
	for (;;) {
		size_t next_sep = FindChildSeparator(type_text, cur, type_end);
		children.push_back(type_text.substr(cur, next_sep - cur));
		if (next_sep >= type_end) {
			break;
		}
		cur = next_sep + 1;
	}
	return children;
}

std::string TypeFromText(const std::string &type_text, bool &has_interval) {
	auto common = CommonPrimitive(type_text, has_interval);
	if (!common.empty()) {
		return common;
	}
	if (type_text == "tinyint") {
		return "TINYINT";
	} else if (type_text == "smallint") {
		return "SMALLINT";
	} else if (type_text == "bigint") {
		return "BIGINT";
	} else if (type_text == "int") {
		return "INTEGER";
	} else if (type_text.find("varchar(") == 0 || type_text == "char" || type_text.find("char(") == 0) {
		return "VARCHAR";
	} else if (type_text.find("decimal(") == 0) {
		auto result = DecimalFromName(type_text);
		if (!result.empty()) {
			return result;
		}
	} else if (type_text.find("array<") == 0) {
		size_t type_end = type_text.rfind('>'); // find last, to deal with nested
		if (type_end != std::string::npos) {
			return TypeFromText(type_text.substr(6, type_end - 6), has_interval) + "[]";
		}
	} else if (type_text.find("map<") == 0) {
		size_t type_end = type_text.rfind('>'); // find last, to deal with nested
		if (type_end != std::string::npos) {
			auto children = SplitChildren(type_text, 4, type_end);
			if (children.size() != 2) {
				throw NotImplementedException("Invalid map specification with " + std::to_string(children.size()) +
				                              " types");
			}
			auto key = TypeFromText(children[0], has_interval);
			return "MAP(" + key + ", " + TypeFromText(children[1], has_interval) + ")";
		}
	} else if (type_text.find("struct<") == 0) {
		size_t type_end = type_text.rfind('>'); // find last, to deal with nested
		if (type_end != std::string::npos) {
			std::string result;
			for (auto &child : SplitChildren(type_text, 7, type_end)) {
				size_t type_sep = child.find(':');
				if (type_sep == std::string::npos) {
					throw NotImplementedException("Invalid struct child type specifier: " + child);
				}
				result += (result.empty() ? "" : ", ") + SqlIdentifier(child.substr(0, type_sep)) + " " +
				          TypeFromText(child.substr(type_sep + 1), has_interval);
			}
			return "STRUCT(" + result + ")";
		}
	}
	throw NotImplementedException("Tried to fallback to unknown type for '" + type_text + "'");
}

// Delta stores a year-month interval as INT32 months and a day-time one as INT64 micros. The reported schema types
// both kinds, but only duckdb-delta's read of the log decodes them, so the report cannot stand in for the log.
// Searching the type text also catches a nested field, e.g. `struct<gap:interval day to second>`.
bool TypeTextHasInterval(const std::string &type_text) {
	static constexpr const char *UNITS[] = {"year", "month", "day", "hour", "minute", "second"};
	auto text = Lower(type_text);
	for (auto pos = text.find("interval "); pos != std::string::npos; pos = text.find("interval ", pos + 1)) {
		auto rest = text.substr(pos + 9);
		for (auto unit : UNITS) {
			if (StartsWith(rest, unit)) {
				return true;
			}
		}
	}
	return false;
}

} // namespace

static std::string ColumnType(const UCColumn &column, bool &has_interval) {
	if (column.type_json.empty()) {
		return TypeFromText(column.type_text, has_interval);
	}
	return TypeFromJson(column.type_json, has_interval);
}

std::string ColumnType(const UCColumn &column) {
	bool has_interval = false;
	return ColumnType(column, has_interval);
}

bool ColumnHasInterval(const UCColumn &column) {
	// In the type it binds to (type_json first) or in its type text, so that neither spelling alone can carry an
	// interval past the checks
	if (TypeTextHasInterval(column.type_text)) {
		return true;
	}
	bool has_interval = false;
	try {
		(void)ColumnType(column, has_interval);
	} catch (std::exception &) {
		// ColumnType reports an unreadable column
	}
	return has_interval;
}

//===--------------------------------------------------------------------===//
// Vended credentials
//===--------------------------------------------------------------------===//
namespace {

bool IsGcsLocation(const std::string &location) {
	return StartsWith(location, "gs://") || StartsWith(location, "gcs://");
}

bool IsAzureLocation(const std::string &location) {
	return StartsWith(location, "abfss://") || StartsWith(location, "abfs://") || StartsWith(location, "az://") ||
	       StartsWith(location, "azure://");
}

struct ParsedAzureLocation {
	std::string scheme_prefix;
	std::string container;
	std::string host;
	std::string rest;
	bool container_at_host = false;
};

ParsedAzureLocation ParseAzureLocation(const std::string &location) {
	ParsedAzureLocation parsed;
	auto scheme_end = location.find("://");
	if (scheme_end == std::string::npos) {
		return parsed;
	}
	auto authority_start = scheme_end + 3;
	parsed.scheme_prefix = location.substr(0, authority_start);
	auto slash = location.find('/', authority_start);
	auto authority =
	    location.substr(authority_start, slash == std::string::npos ? std::string::npos : slash - authority_start);
	auto at = authority.find('@');
	if (at != std::string::npos) {
		auto candidate_host = authority.substr(at + 1);
		if (candidate_host.find('@') == std::string::npos && candidate_host.find('.') != std::string::npos) {
			parsed.container = authority.substr(0, at);
			parsed.host = std::move(candidate_host);
			parsed.rest = slash == std::string::npos ? std::string() : location.substr(slash);
			parsed.container_at_host = true;
		}
		return parsed;
	}
	if (authority.find('.') != std::string::npos) {
		parsed.host = authority;
		if (slash != std::string::npos) {
			auto after_host = location.substr(slash + 1);
			auto path_slash = after_host.find('/');
			auto candidate_container = after_host.substr(0, path_slash);
			if (!candidate_container.empty() && candidate_container.find('@') == std::string::npos) {
				parsed.container = std::move(candidate_container);
				parsed.rest = path_slash == std::string::npos ? std::string() : after_host.substr(path_slash);
			}
		}
	}
	return parsed;
}

void SetText(Factory &factory, Secret &secret, const char *key, const std::string &value) {
	secret.SetValue(key, Value::Create(factory, varchar_t(value)));
}

//! Fills an azure secret from a SAS token. False, with a warning, when no secret can be made.
bool BuildAzureSecret(Context &context, const std::string &location, const UCTableCredentials &credentials,
                      Secret &secret) {
	if (!credentials.HasAzure()) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "credentials.Apply " + location +
		          ": Unity Catalog vended no Azure SAS token for this table, so no secret is created for it; an "
		          "azure secret of your own for this path is used instead.");
		return false;
	}
	auto host = credentials.azure_host.empty() ? ParseAzureLocation(location).host : credentials.azure_host;
	auto dot = host.find('.');
	auto account = host.substr(0, dot);
	if (account.empty()) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "credentials.Apply " + location +
		          ": Unity Catalog vended an Azure SAS token, but the location names no storage account, so no "
		          "secret is created for it.");
		return false;
	}
	// As duckdb-iceberg builds it. The host is <account>.<service>.<endpoint suffix>, and the suffix is not always
	// core.windows.net, the SDK's default.
	auto connection_string = "AccountName=" + account + ";SharedAccessSignature=" + credentials.azure_sas_token;
	if (dot != std::string::npos) {
		auto suffix = host.find('.', dot + 1);
		if (suffix != std::string::npos && suffix + 1 < host.size()) {
			connection_string += ";EndpointSuffix=" + host.substr(suffix + 1);
		}
	}
	auto &factory = context.GetFactory();
	secret.SetType("azure");
	SetText(factory, secret, "account_name", account);
	SetText(factory, secret, "connection_string", connection_string);
	return true;
}

//! Fills the secret vended credentials make for `location`, chosen by its scheme: gcs (bearer token) for gs:// and
//! gcs://, azure (a SAS connection string) for abfss://, abfs://, az:// and azure://, else s3. False, with a warning,
//! when nothing usable for that cloud was vended: then no secret should exist, so that the user's own secrets for
//! the path are found.
bool BuildVendedSecret(Context &context, const std::string &location, const UCTableCredentials &credentials,
                       const std::string &aws_region, Secret &secret) {
	auto &factory = context.GetFactory();
	// Dispatch on the storage scheme rather than on which credential arrived: a credential for another cloud
	// cannot serve this location, and a secret built from it would surface much later as an opaque auth failure.
	if (IsGcsLocation(location)) {
		if (!credentials.HasGcp()) {
			// No secret at all: an empty s3 one would serve gs:// too (httpfs looks up s3 secrets before gcs
			// ones), so a read would go out unsigned instead of with the user's gcs secret.
			UCLog(context, LogLevel::LOG_WARNING,
			      "credentials.Apply " + location +
			          ": Unity Catalog vended no GCP credential for this table, so no secret is created for it; a "
			          "gcs secret of your own for this path is used instead.");
			return false;
		}
		secret.SetType("gcs");
		SetText(factory, secret, "bearer_token", credentials.bearer_token);
		return true;
	}
	if (IsAzureLocation(location)) {
		return BuildAzureSecret(context, location, credentials, secret);
	}
	if (!credentials.HasAws()) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "credentials.Apply " + location +
		          ": Unity Catalog vended no AWS credential for this table, so no secret is created for it; an s3 "
		          "secret of your own for this path is used instead.");
		return false;
	}
	secret.SetType("s3");
	SetText(factory, secret, "key_id", credentials.key_id);
	SetText(factory, secret, "secret", credentials.secret);
	SetText(factory, secret, "session_token", credentials.session_token);
	SetText(factory, secret, "region", credentials.region.empty() ? aws_region : credentials.region);
	return true;
}

} // namespace

std::vector<std::string> VendedSecretScopes(const std::string &location) {
	if (!StartsWith(location, "abfss://") && !StartsWith(location, "abfs://")) {
		return {location};
	}
	auto parsed = ParseAzureLocation(location);
	if (parsed.container.empty() || parsed.host.empty()) {
		return {location};
	}
	auto rest = parsed.rest.empty() ? std::string("/") : parsed.rest;
	if (parsed.container_at_host) {
		return {location, parsed.scheme_prefix + parsed.host + "/" + parsed.container + rest};
	}
	return {location, parsed.scheme_prefix + parsed.container + "@" + parsed.host + rest};
}

void ApplyVendedCredentials(Context &context, const std::string &name, const std::string &location,
                            const UCTableCredentials &credentials, const std::string &aws_region,
                            const std::string &persist_type) {
	auto secret = Secret::Create(context.GetFactory());
	if (!BuildVendedSecret(context, location, credentials, aws_region, secret)) {
		// Credentials applied earlier may have left one; it would still be found first.
		if (context.GetSecretByName(name)) {
			auto connection = context.ConnectInTransaction();
			// A transaction secret of the name is dropped before any other
			auto scope = persist_type == "transaction" ? std::string() : Lower(persist_type) + " ";
			auto result = connection.Execute("DROP " + scope + "SECRET IF EXISTS " + SqlIdentifier(name));
			while (true) {
				auto chunk = result.FetchChunk();
				if (!chunk || chunk.GetRowCount() == 0) {
					break;
				}
			}
		}
		return;
	}
	secret.SetName(name).SetProvider("config").SetPersistType(persist_type);
	for (auto &scope : VendedSecretScopes(location)) {
		secret.AddScope(scope);
	}
	context.CreateSecret(secret, SecretOnConflict::REPLACE);
}

//===--------------------------------------------------------------------===//
// Locations and the Delta log
//===--------------------------------------------------------------------===//
static bool IsSeparator(char c) {
	return c == '/' || c == '\\';
}

std::string NormalizeLocation(const std::string &location) {
	auto spelled = location;
	if (StartsWith(Lower(spelled), "file:")) {
		spelled = spelled.substr(5);
		auto first = spelled.find_first_not_of('/');
		spelled = "/" + (first == std::string::npos ? std::string() : spelled.substr(first));
	}
	auto first_slash = spelled.find_first_of("/\\");
	char separator = first_slash == std::string::npos ? '/' : spelled[first_slash];
	// The base is `<scheme>://<authority>/` for a URI and the root of an absolute local path; it is kept as it is
	std::string base;
	size_t path_start = 0;
	bool absolute = false;
	auto scheme_pos = spelled.find("://");
	if (scheme_pos != std::string::npos && scheme_pos > 1 && scheme_pos < first_slash) {
		auto authority_start = scheme_pos + 3;
		auto path_begin = spelled.find('/', authority_start);
		base = Lower(spelled.substr(0, authority_start)) +
		       spelled.substr(authority_start,
		                      path_begin == std::string::npos ? std::string::npos : path_begin - authority_start) +
		       "/";
		path_start = path_begin == std::string::npos ? spelled.size() : path_begin + 1;
		absolute = true;
	} else if (!spelled.empty() && IsSeparator(spelled[0])) {
		base = std::string(1, separator);
		path_start = 1;
		absolute = true;
	}
	// `.` and empty segments dropped, `..` resolved; a leading `..` of an absolute path cannot climb above it
	std::vector<std::string> segments;
	size_t begin = path_start;
	for (size_t pos = path_start; pos <= spelled.size(); pos++) {
		if (pos < spelled.size() && !IsSeparator(spelled[pos])) {
			continue;
		}
		auto segment = spelled.substr(begin, pos - begin);
		begin = pos + 1;
		if (segment.empty() || segment == ".") {
			continue;
		}
		if (segment == ".." && !segments.empty() && segments.back() != "..") {
			segments.pop_back();
		} else if (!(segment == ".." && absolute && segments.empty())) {
			segments.push_back(std::move(segment));
		}
	}
	auto result = base;
	for (idx_t i = 0; i < segments.size(); i++) {
		result += (i ? std::string(1, separator) : std::string()) + segments[i];
	}
	return result;
}

//! False if `path` does not exist and `allow_missing` is set
static bool ReadWholeFile(FileSystem &fs, const std::string &path, bool allow_missing, std::string &content) {
	std::optional<FileHandle> handle;
	try {
		handle.emplace(fs.OpenFile(path, {FileFlags::READ}));
	} catch (FileNotFoundException &) {
		if (!allow_missing) {
			throw;
		}
		return false;
	}
	content.clear();
	std::string buf(64ULL * 1024, '\0');
	idx_t n;
	while ((n = handle->Read(&buf[0], buf.size())) > 0) {
		content.append(buf.data(), n);
	}
	return true;
}

// An exclusive create refused because the path exists: LocalFileSystem reports errno=EEXIST, which arrives as
// FileExistsException. duckdb-azure before that tag says it only in the message; LocalFileSystem on Windows says
// neither.
static bool IsAlreadyExistsError(const std::exception_ptr &error) {
	try {
		std::rethrow_exception(error);
	} catch (FileExistsException &) {
		return true;
	} catch (std::exception &e) {
		return std::string(e.what()).find("ExclusiveCreate specified while file already exists") != std::string::npos;
	} catch (...) {
		return false;
	}
}

bool CopyStagedCommitToDeltaLog(Context &context, const std::string &src, const std::string &dst) {
	auto fs = context.GetFileSystem();
	// Read the whole source first, so a failed read leaves nothing at dst. Staged commits are small
	// JSON files.
	std::string content;
	ReadWholeFile(fs, src, false, content);

	// No NULL_IF_EXISTS: duckdb-azure before c0f1d34 (duckdb/duckdb-azure#224) creates an empty file and
	// then returns null for it. An existing dst fails the create instead, at open or, on object stores
	// that publish at close, at Close().
	std::exception_ptr create_error;
	try {
		auto dst_file = fs.OpenFile(dst, {FileFlags::WRITE, FileFlags::FILE_CREATE, FileFlags::EXCLUSIVE_CREATE});
		idx_t written = 0;
		while (written < content.size()) {
			auto n = dst_file.Write(content.data() + written, content.size() - written);
			if (n == 0) {
				throw IOException("Staged commit backfill: could not write '" + dst + "'");
			}
			written += n;
		}
		dst_file.Close();
		return true;
	} catch (std::exception &) {
		create_error = std::current_exception();
	}

	// Whatever the error, the version is backfilled if dst holds exactly the staged commit: not every
	// file system reports "exists" in a form we recognize, and a lost answer can hide a write that went
	// through. Anything else at dst stays as it is and stops the backfill. A file can exist before it is
	// complete (empty from open to close on local disk and Azure, a prefix after an intermediate flush, or
	// left so by a writer that died), and a peer may still be writing it.
	std::string existing;
	bool found;
	try {
		found = ReadWholeFile(fs, dst, true, existing);
	} catch (std::exception &) {
		std::rethrow_exception(create_error);
	}
	if (found && existing == content) {
		return false;
	}
	// Name the file only for an error we know means "exists"; pass any other on unchanged
	if (!IsAlreadyExistsError(create_error)) {
		std::rethrow_exception(create_error);
	}
	throw IOException("Staged commit backfill: '" + dst + "' exists but does not hold the staged commit '" + src +
	                  "' (" + std::to_string(existing.size()) + " of " + std::to_string(content.size()) +
	                  " bytes, or different content). If no other writer is filling it, delete it so the next "
	                  "backfill can copy it.");
}

} // namespace uc_v2
