//===----------------------------------------------------------------------===//
// The unity_catalog database: schemas and tables listed from UC, each table
// forwarding to a hidden Delta database the delta extension serves.
//===----------------------------------------------------------------------===//
#include "uc_v2.hpp"

#include "yyjson.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>

namespace uc_v2 {

using namespace duckdb_yyjson; // NOLINT

namespace {

constexpr const char *CATALOG_TYPE = "unity_catalog";
constexpr const char *COMMIT_FUNCTION = "__uc_commit_staged";
constexpr const char *DEFAULT_SCHEMA = "main";

Exception CatalogError(const std::string &message) {
	return Exception(DUCKDB_V2_ERROR_DATABASE_CATALOG, message);
}

std::vector<std::vector<Value>> FetchAll(QueryResult result) {
	std::vector<std::vector<Value>> rows;
	while (true) {
		auto chunk = result.FetchChunk();
		if (!chunk || chunk.GetRowCount() == 0) {
			break;
		}
		std::vector<Vector> vectors;
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			vectors.push_back(chunk.GetVector(c));
		}
		for (idx_t r = 0; r < chunk.GetRowCount(); r++) {
			std::vector<Value> row;
			for (auto &vector : vectors) {
				row.push_back(vector.GetValue(r));
			}
			rows.push_back(std::move(row));
		}
	}
	return rows;
}

std::string ValueText(const Value &value) {
	return value.IsNull() ? std::string() : value.ToText();
}

std::string RTrimSlash(std::string text) {
	while (!text.empty() && text.back() == '/') {
		text.pop_back();
	}
	return text;
}

bool IsLocalLocation(const std::string &location) {
	return StartsWith(location, "file:") || StartsWith(location, "/") || location.find("://") == std::string::npos;
}

//! Runs `sql` on a connection of its own, outside the caller's transaction
void RunDetached(Context &context, const std::string &sql) {
	auto connection = context.Connect();
	connection.Execute(sql).Drain();
}

//===--------------------------------------------------------------------===//
// Delta properties
//===--------------------------------------------------------------------===//
//! The `delta.*` keys kernel's create-table builder takes; it rejects every other one. Keys outside the `delta.`
//! namespace are the table's own and are passed through.
bool CreatableDeltaProperty(const std::string &key) {
	static constexpr const char *CREATABLE[] = {"delta.appendOnly",
	                                            "delta.checkpointInterval",
	                                            "delta.checkpointPolicy",
	                                            "delta.checkpoint.writeStatsAsJson",
	                                            "delta.checkpoint.writeStatsAsStruct",
	                                            "delta.columnMapping.mode",
	                                            "delta.dataSkippingNumIndexedCols",
	                                            "delta.dataSkippingStatsColumns",
	                                            "delta.deletedFileRetentionDuration",
	                                            "delta.enableChangeDataFeed",
	                                            "delta.enableDeletionVectors",
	                                            "delta.enableExpiredLogCleanup",
	                                            "delta.enableIcebergCompatV3",
	                                            "delta.enableInCommitTimestamps",
	                                            "delta.enableRowTracking",
	                                            "delta.enableTypeWidening",
	                                            "delta.logRetentionDuration",
	                                            "delta.parquet.format.version",
	                                            "delta.setTransactionRetentionDuration"};
	if (!StartsWith(key, "delta.")) {
		return true;
	}
	for (auto creatable : CREATABLE) {
		if (key == creatable) {
			return true;
		}
	}
	return false;
}

std::vector<std::string> JsonStringArray(yyjson_val *arr) {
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

std::vector<std::pair<std::string, std::string>> JsonStringMap(yyjson_val *obj) {
	std::vector<std::pair<std::string, std::string>> result;
	if (!obj || !yyjson_is_obj(obj)) {
		return result;
	}
	size_t idx, max;
	yyjson_val *key, *val;
	yyjson_obj_foreach(obj, idx, max, key, val) {
		if (yyjson_is_str(val)) {
			result.emplace_back(yyjson_get_str(key), yyjson_get_str(val));
		}
	}
	return result;
}

std::string ReadFile(Context &context, const std::string &path) {
	auto fs = context.GetFileSystem();
	auto handle = fs.OpenFile(path, {FileFlags::READ});
	std::string content;
	std::string buffer(64ULL * 1024, '\0');
	idx_t n;
	while ((n = handle.Read(&buffer[0], buffer.size())) > 0) {
		content.append(buffer.data(), n);
	}
	return content;
}

//! What the table's own version 0 says it is. UC is told this rather than what the statement asked for, so the
//! catalog cannot describe a table that differs from its log.
UCCommittedTable ReadCommittedTable(Context &context, const std::string &name, const std::string &location) {
	auto log_entry = RTrimSlash(location) + "/_delta_log/00000000000000000000.json";
	auto contents = ReadFile(context, log_entry);
	UCCommittedTable result;
	result.name = name;
	result.location = location;
	size_t start = 0;
	while (start < contents.size()) {
		auto end = contents.find('\n', start);
		if (end == std::string::npos) {
			end = contents.size();
		}
		auto line = contents.substr(start, end - start);
		start = end + 1;
		if (line.find_first_not_of(" \t\r") == std::string::npos) {
			continue;
		}
		auto doc = yyjson_read(line.c_str(), line.size(), YYJSON_READ_NOFLAG);
		if (!doc) {
			throw IOException("Could not read the committed Delta log at " + log_entry);
		}
		auto root = yyjson_doc_get_root(doc);
		if (auto protocol = yyjson_obj_get(root, "protocol")) {
			result.min_reader_version = yyjson_get_sint(yyjson_obj_get(protocol, "minReaderVersion"));
			result.min_writer_version = yyjson_get_sint(yyjson_obj_get(protocol, "minWriterVersion"));
			result.reader_features = JsonStringArray(yyjson_obj_get(protocol, "readerFeatures"));
			result.writer_features = JsonStringArray(yyjson_obj_get(protocol, "writerFeatures"));
		}
		if (auto commit_info = yyjson_obj_get(root, "commitInfo")) {
			// With inCommitTimestamp the authoritative one is there; `timestamp` is what a writer without it records
			auto ict = yyjson_obj_get(commit_info, "inCommitTimestamp");
			auto written = yyjson_obj_get(commit_info, "timestamp");
			result.last_commit_timestamp_ms = yyjson_get_sint(ict ? ict : written);
		}
		if (auto metadata = yyjson_obj_get(root, "metaData")) {
			auto schema_string = yyjson_obj_get(metadata, "schemaString");
			if (schema_string && yyjson_is_str(schema_string)) {
				result.schema_json = yyjson_get_str(schema_string);
			}
			result.partition_columns = JsonStringArray(yyjson_obj_get(metadata, "partitionColumns"));
			result.properties = JsonStringMap(yyjson_obj_get(metadata, "configuration"));
		}
		yyjson_doc_free(doc);
	}
	if (result.schema_json.empty()) {
		throw IOException("The committed Delta log at " + log_entry + " holds no schema");
	}
	if (result.last_commit_timestamp_ms == 0) {
		throw IOException("The committed Delta log at " + log_entry + " holds no commit timestamp");
	}
	return result;
}

class UCDatabase;
class UCSchema;
class UCTableEntry;

//===--------------------------------------------------------------------===//
// A table UC lists, and the hidden Delta database it forwards to
//===--------------------------------------------------------------------===//
struct UCTableState {
	explicit UCTableState(UCTable table_p) : table(std::move(table_p)) {
	}

	bool HasDeltaFeature(const std::string &feature) const {
		auto it = table.properties.find("delta.feature." + feature);
		return it != table.properties.end() && it->second == "supported";
	}
	bool IsCatalogManaged() const {
		// Databricks' preview spelling, then the GA / OSS UC v0.5+ one
		return HasDeltaFeature("catalogOwned-preview") || HasDeltaFeature("catalogManaged");
	}

	UCTable table;
	//! Guards everything below
	std::mutex lock;
	//! The generation of the hidden database the current entry forwards to
	uint64_t generation = 0;
	bool attached = false;
	//! Set once this catalog ratified a commit: the next transaction attaches the next generation
	bool dirty = false;
	std::string etag;
	std::optional<int64_t> backfilled_version;
	//! Every entry handed out, which DuckDB may still hold; the last is the current one
	std::vector<std::unique_ptr<UCTableEntry>> entries;
};

class UCTransaction : public VirtualCatalogTransaction {
public:
	void Commit(Context &) override {
	}
	void Rollback(Context &) override {
	}

	//! The entry each table was resolved to in this transaction: it keeps reading the database it first read
	std::unordered_map<UCTableState *, UCTableEntry *> resolved;
	//! Set by PlanCreateTableAs, for the CreateTable that follows it
	bool creating_as = false;
	//! The table a CREATE TABLE ... AS created, and the types its rows arrive in
	UCTableEntry *created_as = nullptr;
	std::vector<LogicalType> created_as_types;
};

class UCDatabase : public VirtualDatabase {
public:
	explicit UCDatabase(VirtualCatalog::AttachInput &input);

	auto BeginTransaction(BeginTransactionInput &input) -> std::unique_ptr<VirtualCatalogTransaction> override {
		return std::make_unique<UCTransaction>();
	}
	auto FindSchema(SchemaFindInput &input) -> VirtualSchemaEntry * override;
	auto ListSchemas(SchemaListInput &input) -> void override;
	auto OnDetach(Context &context) -> void override;
	auto Checkpoint(Context &context, bool force) -> void override {
		throw NotImplementedException("Unsupported: CHECKPOINT <catalog> unsupported in unity_catalog; please use "
		                              "function unity_catalog_checkpoint_table() for per-table checkpoints.");
	}
	auto GetDatabaseSize(DatabaseSizeInput &input) -> uint64_t override {
		if (default_schema.empty()) {
			throw InvalidInputException("Attempting to fetch the database size - but no database was provided "
			                            "in the connection string");
		}
		return 0;
	}

	UCSchema *GetSchema(Context &context, const std::string &name);
	std::string NextCreateName() {
		return "__unity_catalog_internal_create_" + attach_name + "_" + std::to_string(++create_counter);
	}

	//! The name the database is attached under
	std::string attach_name;
	//! The name of the catalog in UC: the path given to ATTACH
	std::string catalog_name;
	UCCredentials credentials;
	bool read_only = false;
	std::string default_schema;

private:
	void EnsureLoaded(Context &context);

	std::mutex lock;
	bool loaded = false;
	std::map<std::string, std::unique_ptr<UCSchema>> schemas;
	std::atomic<uint64_t> create_counter {0};
};

class UCSchema : public VirtualSchemaEntry {
public:
	UCSchema(UCDatabase &database, const std::string &name) : VirtualSchemaEntry(database, name), name(name) {
	}

	auto FindTable(TableFindInput &input) -> VirtualCatalogEntry * override;
	auto ListTables(TableListInput &input) -> void override;
	auto CreateTable(TableCreateInput &input) -> VirtualTableEntry & override;
	auto PlanCreateTableAs(ModifyPlanInput &input) -> void override;

	UCDatabase &GetUCDatabase() const {
		return GetDatabase().Cast<UCDatabase>();
	}
	//! The state of a listed table, or null
	UCTableState *FindState(Context &context, const std::string &table_name);
	//! Lists the tables again on the next lookup
	void Invalidate() {
		std::lock_guard<std::mutex> guard(lock);
		loaded = false;
	}
	//! The entry for `state` this transaction resolves to, its hidden database attached
	UCTableEntry &Resolve(Context &context, UCTransaction &transaction, UCTableState &state);
	std::vector<UCTableState *> AllStates();

	std::string name;

private:
	void EnsureLoaded(Context &context);
	UCTableEntry &CurrentEntry(Context &context, UCTableState &state);
	std::string HiddenName(const UCTableState &state, uint64_t generation) const;
	void Attach(Context &context, UCTableState &state, const std::string &hidden);
	void RefreshCredentials(Context &context, UCTableState &state);
	//! Writes version 0 of a new table, registers it with UC and returns its entry
	UCTableEntry &CreateNewTable(Context &context, UCTransaction &transaction, TableCreateInput &input);
	//! Registers the EXTERNAL table whose version 0 `committed` describes. When UC refuses, the version 0 goes if UC
	//! refused the name and nothing else is registered at the location, and stays with a warning otherwise.
	void RegisterExternalTable(Context &context, const UCCommittedTable &committed, bool created_directory);
	//! Who is registered at `location` in any schema of the catalog: empty when nobody is, "unknown: ..." when the
	//! catalog cannot be listed
	std::string RegisteredAt(Context &context, const std::string &location);

	std::mutex lock;
	bool loaded = false;
	std::map<std::string, std::shared_ptr<UCTableState>> tables;
	//! Tables a later listing no longer has: their entries must outlive the transactions that hold them
	std::vector<std::shared_ptr<UCTableState>> dropped;
};

//===--------------------------------------------------------------------===//
// The table entry
//===--------------------------------------------------------------------===//
VirtualTableInfo MakeTableInfo(Context &context, const UCTable &table, const std::string &hidden) {
	auto &factory = context.GetFactory();
	VirtualTableInfo info(table.name);
	auto columns = table.columns;
	// `position` is the API's ordering contract; stable, so ties keep their listed order
	std::stable_sort(columns.begin(), columns.end(),
	                 [](const UCColumn &left, const UCColumn &right) { return left.position < right.position; });
	for (auto &column : columns) {
		// The scan binds to the Delta log, so a reported type this build cannot read only shows in the listing
		LogicalType type = factory.ParseType("VARCHAR");
		try {
			type = factory.ParseType(ColumnType(column));
		} catch (std::exception &) {
		}
		info.AddColumn(column.name, std::move(type));
	}
	if (columns.empty()) {
		info.AddColumn("__unknown", factory.ParseType("VARCHAR"));
	}
	info.SetForward(hidden, "main", table.name);
	return info;
}

//! The rows of a CREATE TABLE ... AS, inserted into the table it created once they all arrived
class UCCreateAsInsert : public VirtualTableModification {
public:
	UCCreateAsInsert(Context &context, const std::string &target, std::vector<LogicalType> types)
	    : connection(context.Connect()),
	      appender(connection, "INSERT INTO " + target + " SELECT * FROM __uc_rows", std::move(types), "__uc_rows") {
	}

	void Sink(SinkInput &input) override {
		auto chunk = input.GetChunk();
		std::lock_guard<std::mutex> guard(lock);
		row_count += chunk.GetRowCount();
		appender.AppendChunk(chunk);
	}

	void Finalize(FinalizeInput &input) override {
		std::lock_guard<std::mutex> guard(lock);
		if (row_count > 0) {
			// One statement of its own: the delta extension commits it as the table's version 1
			appender.Flush();
		}
		input.SetRowCount(row_count);
	}

private:
	Connection connection;
	Appender appender;
	std::mutex lock;
	idx_t row_count = 0;
};

class UCTableEntry : public VirtualTableEntry {
public:
	UCTableEntry(UCSchema &schema, const VirtualTableInfo &info, std::string hidden_p)
	    : VirtualTableEntry(schema, info), hidden(std::move(hidden_p)) {
	}

	auto BeginModification(ModifyBeginInput &input) -> std::unique_ptr<VirtualTableModification> override {
		auto &transaction = input.GetTransaction().Cast<UCTransaction>();
		if (transaction.created_as != this) {
			throw InternalException("A Unity Catalog table is modified through its Delta table, not directly");
		}
		auto types = std::move(transaction.created_as_types);
		transaction.created_as = nullptr;
		auto target = SqlIdentifier(hidden) + ".main." + SqlIdentifier(std::string(GetName()));
		return std::make_unique<UCCreateAsInsert>(input.GetContext(), target, std::move(types));
	}

	//! The hidden database this entry forwards to
	std::string hidden;
};

//===--------------------------------------------------------------------===//
// The database
//===--------------------------------------------------------------------===//
std::optional<Secret> FindCatalogSecret(Context &context, const std::string &secret_name) {
	if (!secret_name.empty()) {
		auto secret = context.GetSecretByName(secret_name);
		if (!secret) {
			throw BinderException("Secret with name \"" + secret_name + "\" not found");
		}
		return secret;
	}
	if (auto secret = context.GetSecretByName("__default_unity_catalog")) {
		return secret;
	}
	return context.GetSecretByName("__default_uc");
}

std::string SecretText(const Secret &secret, const char *key) {
	auto value = secret.GetValue(key);
	return value ? ValueText(*value) : std::string();
}

UCDatabase::UCDatabase(VirtualCatalog::AttachInput &input)
    : VirtualDatabase(input), attach_name(input.GetName()), catalog_name(input.GetPath()),
      read_only(input.IsReadOnly()) {
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	std::string secret_name;
	if (auto value = input.GetOption("secret")) {
		secret_name = ValueText(*value);
	}
	if (auto value = input.GetOption("default_schema")) {
		default_schema = ValueText(*value);
	}
	if (auto value = input.GetOption("use_irc_scan_plan")) {
		if (!value->IsNull() && value->Cast(factory, factory.ParseType("BOOLEAN")).Get<bool>()) {
			UCLog(context, LogLevel::LOG_WARNING,
			      "ATTACH option USE_IRC_SCAN_PLAN is ignored: this build does not plan scans through Iceberg REST, "
			      "so tables are read through their Delta log");
		}
	}
	if (input.GetOption("api_irc_endpoint_override")) {
		UCLog(
		    context, LogLevel::LOG_WARNING,
		    "ATTACH option API_IRC_ENDPOINT_OVERRIDE is ignored: this build does not plan scans through Iceberg REST");
	}
	if (auto secret = FindCatalogSecret(context, secret_name)) {
		credentials.token = SecretText(*secret, "token");
		credentials.endpoint = RTrimSlash(SecretText(*secret, "endpoint"));
		credentials.aws_region = SecretText(*secret, "aws_region");
	}
	if (default_schema.empty()) {
		try {
			default_schema = api::GetDefaultSchema(context, credentials);
		} catch (std::exception &ex) {
			UCLog(context, LogLevel::LOG_ERROR, std::string("api.GetDefaultSchema failed: ") + ex.what());
		}
	}
	if (default_schema.empty()) {
		// `USE <catalog>` then fails instead of selecting a schema that is not there
		input.ClearDefaultSchema();
	} else {
		input.SetDefaultSchema(default_schema);
	}
}

void UCDatabase::EnsureLoaded(Context &context) {
	if (loaded) {
		return;
	}
	for (auto &schema : api::GetSchemas(context, catalog_name, credentials)) {
		if (schema.schema_name == "information_schema" || schemas.count(schema.schema_name)) {
			continue;
		}
		schemas.emplace(schema.schema_name, std::make_unique<UCSchema>(*this, schema.schema_name));
	}
	loaded = true;
}

UCSchema *UCDatabase::GetSchema(Context &context, const std::string &name) {
	std::lock_guard<std::mutex> guard(lock);
	EnsureLoaded(context);
	auto it = schemas.find(name);
	return it == schemas.end() ? nullptr : it->second.get();
}

auto UCDatabase::FindSchema(SchemaFindInput &input) -> VirtualSchemaEntry * {
	auto name = std::string(input.GetName());
	if (name == DEFAULT_SCHEMA && default_schema != DEFAULT_SCHEMA) {
		if (default_schema.empty()) {
			throw InvalidInputException(
			    "Default schema for catalog '" + attach_name +
			    "' not found. This means auto-detection of default schema failed. Please specify a DEFAULT_SCHEMA on "
			    "ATTACH: `ATTACH '..' (TYPE unity_catalog, DEFAULT_SCHEMA 'my_schema')`");
		}
		name = default_schema;
	}
	return GetSchema(input.GetContext(), name);
}

auto UCDatabase::ListSchemas(SchemaListInput &input) -> void {
	std::lock_guard<std::mutex> guard(lock);
	EnsureLoaded(input.GetContext());
	for (auto &entry : schemas) {
		input.Add(*entry.second);
	}
}

auto UCDatabase::OnDetach(Context &context) -> void {
	std::vector<std::string> hidden;
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto &schema : schemas) {
			for (auto state : schema.second->AllStates()) {
				std::lock_guard<std::mutex> state_guard(state->lock);
				if (state->attached && !state->entries.empty()) {
					hidden.push_back(state->entries.back()->hidden);
				}
			}
		}
	}
	for (auto &name : hidden) {
		try {
			RunDetached(context, "DETACH DATABASE IF EXISTS " + SqlIdentifier(name));
		} catch (std::exception &ex) {
			UCLog(context, LogLevel::LOG_WARNING, "OnDetach could not detach " + name + ": " + ex.what());
		}
	}
}

//===--------------------------------------------------------------------===//
// The schema
//===--------------------------------------------------------------------===//
void UCSchema::EnsureLoaded(Context &context) {
	if (loaded) {
		return;
	}
	auto &database = GetUCDatabase();
	auto listed = api::GetTables(context, database.catalog_name, name, database.credentials);
	std::map<std::string, std::shared_ptr<UCTableState>> fresh;
	for (auto &table : listed) {
		if (table.name.empty()) {
			continue;
		}
		auto existing = tables.find(table.name);
		if (existing != tables.end() && existing->second->table.table_id == table.table_id) {
			fresh.emplace(table.name, existing->second);
			continue;
		}
		auto table_name = table.name;
		fresh.emplace(table_name, std::make_shared<UCTableState>(std::move(table)));
	}
	for (auto &entry : tables) {
		auto it = fresh.find(entry.first);
		if (it == fresh.end() || it->second != entry.second) {
			dropped.push_back(entry.second);
		}
	}
	tables = std::move(fresh);
	loaded = true;
}

std::vector<UCTableState *> UCSchema::AllStates() {
	std::lock_guard<std::mutex> guard(lock);
	std::vector<UCTableState *> result;
	for (auto &entry : tables) {
		result.push_back(entry.second.get());
	}
	for (auto &state : dropped) {
		result.push_back(state.get());
	}
	return result;
}

UCTableState *UCSchema::FindState(Context &context, const std::string &table_name) {
	std::lock_guard<std::mutex> guard(lock);
	EnsureLoaded(context);
	auto it = tables.find(table_name);
	return it == tables.end() ? nullptr : it->second.get();
}

std::string UCSchema::HiddenName(const UCTableState &state, uint64_t generation) const {
	// Named after the attachment, not the catalog: one catalog can be attached twice
	auto result = "__unity_catalog_internal_" + GetUCDatabase().attach_name + "_" + name + "_" + state.table.name;
	return generation == 0 ? result : result + "_" + std::to_string(generation);
}

//! Requires state.lock
UCTableEntry &UCSchema::CurrentEntry(Context &context, UCTableState &state) {
	if (state.entries.empty()) {
		auto hidden = HiddenName(state, state.generation);
		state.entries.push_back(
		    std::make_unique<UCTableEntry>(*this, MakeTableInfo(context, state.table, hidden), hidden));
	}
	return *state.entries.back();
}

void UCSchema::RefreshCredentials(Context &context, UCTableState &state) {
	auto &location = state.table.storage_location;
	if (location.empty() || IsLocalLocation(location)) {
		return;
	}
	auto &database = GetUCDatabase();
	auto catalog_managed = state.IsCatalogManaged();
	// Databricks refuses READ_WRITE for a MANAGED table that is not catalog-managed, which has nothing to backfill
	bool write = !database.read_only && (catalog_managed || Lower(state.table.table_type) != "managed");
	auto credentials =
	    api::GetTableCredentials(context, state.table.catalog_name, state.table.schema_name, state.table.name,
	                             state.table.table_id, catalog_managed, write, database.credentials);
	ApplyVendedCredentials(context, "__internal_uc_" + state.table.table_id, location, credentials,
	                       database.credentials.aws_region);
}

//! Requires state.lock
void UCSchema::Attach(Context &context, UCTableState &state, const std::string &hidden) {
	auto &database = GetUCDatabase();
	auto &table = state.table;
	std::string options = "TYPE delta, CHILD_CATALOG_MODE true, INTERNAL_TABLE_NAME " + SqlString(table.name) +
	                      ", UNITY_TABLE_ID " + SqlString(table.table_id);
	if (database.read_only) {
		options += ", READ_ONLY";
	}
	if (state.IsCatalogManaged()) {
		auto commits = api::LoadTable(context, table.catalog_name, table.schema_name, table.name, database.credentials);
		options += ", PARENT_CATALOG " + SqlString(database.attach_name) + ", PARENT_CATALOG_SCHEMA " +
		           SqlString(name) + ", PARENT_COMMIT true, MAX_CATALOG_VERSION " +
		           std::to_string(commits.ratified_version);
		auto sorted = commits.commits;
		std::sort(sorted.begin(), sorted.end(),
		          [](const UCCommit &left, const UCCommit &right) { return left.version < right.version; });
		auto location = RTrimSlash(table.storage_location);
		// Publishing staged commits into _delta_log/ is a writer's duty: a read-only attach leaves storage alone
		if (!database.read_only) {
			for (auto &commit : sorted) {
				if (state.backfilled_version && commit.version <= *state.backfilled_version) {
					continue;
				}
				auto src = location + "/_delta_log/_staged_commits/" + commit.file_name;
				char published[32];
				snprintf(published, sizeof(published), "%020lld", static_cast<long long>(commit.version));
				auto dst = location + "/_delta_log/" + published + ".json";
				try {
					CopyStagedCommitToDeltaLog(context, src, dst);
					state.backfilled_version = commit.version;
				} catch (std::exception &ex) {
					// Stop at a gap; staged commits pile up until UC refuses more, so say so
					UCLog(context, LogLevel::LOG_WARNING,
					      "api.BackfillCommits version=" + std::to_string(commit.version) + " src=" + src +
					          " dst=" + dst + " failed: " + ex.what());
					break;
				}
			}
		}
		state.etag = commits.etag;
		if (!sorted.empty()) {
			std::string tail;
			for (auto &commit : sorted) {
				tail += (tail.empty() ? "" : ", ");
				tail +=
				    "{'version': " + std::to_string(commit.version) +
				    "::BIGINT, 'timestamp': " + std::to_string(commit.timestamp) + "::BIGINT, 'file_name': " +
				    SqlString(location + "/_delta_log/_staged_commits/" + commit.file_name) +
				    ", 'file_size': " + std::to_string(commit.file_size) +
				    "::BIGINT, 'file_modification_timestamp': " + std::to_string(commit.file_modification_timestamp) +
				    "::BIGINT}";
			}
			options += ", LOG_TAIL [" + tail + "]";
		}
	}
	context.AutoloadExtension("delta");
	RunDetached(context, "ATTACH OR REPLACE " + SqlString(table.storage_location) + " AS " + SqlIdentifier(hidden) +
	                         " (" + options + ")");
}

UCTableEntry &UCSchema::Resolve(Context &context, UCTransaction &transaction, UCTableState &state) {
	auto resolved = transaction.resolved.find(&state);
	if (resolved != transaction.resolved.end()) {
		return *resolved->second;
	}
	if (Lower(state.table.data_source_format) != "delta") {
		throw NotImplementedException("Table '" + state.table.name + "' is of unsupported format '" +
		                              state.table.data_source_format +
		                              "': this build of the unity_catalog extension reads Delta tables only");
	}
	// Before attaching: the attach may backfill, which needs them
	RefreshCredentials(context, state);
	std::string retired;
	UCTableEntry *entry;
	{
		std::lock_guard<std::mutex> guard(state.lock);
		if (state.attached && state.dirty) {
			// A commit this catalog ratified: the attached database's catalog version is behind
			retired = state.entries.back()->hidden;
			state.generation++;
			auto hidden = HiddenName(state, state.generation);
			state.entries.push_back(
			    std::make_unique<UCTableEntry>(*this, MakeTableInfo(context, state.table, hidden), hidden));
			state.attached = false;
		}
		entry = &CurrentEntry(context, state);
		if (!state.attached) {
			state.dirty = false;
			Attach(context, state, entry->hidden);
			state.attached = true;
		}
	}
	if (!retired.empty()) {
		try {
			RunDetached(context, "DETACH DATABASE IF EXISTS " + SqlIdentifier(retired));
		} catch (std::exception &ex) {
			UCLog(context, LogLevel::LOG_DEBUG, "could not detach " + retired + " yet: " + ex.what());
		}
	}
	transaction.resolved[&state] = entry;
	return *entry;
}

auto UCSchema::FindTable(TableFindInput &input) -> VirtualCatalogEntry * {
	auto &context = input.GetContext();
	auto state = FindState(context, std::string(input.GetName()));
	if (!state) {
		return nullptr;
	}
	return &Resolve(context, input.GetTransaction().Cast<UCTransaction>(), *state);
}

auto UCSchema::ListTables(TableListInput &input) -> void {
	if (input.GetKind() == TableListInput::Kind::VIEW) {
		return;
	}
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<UCTransaction>();
	std::vector<std::shared_ptr<UCTableState>> states;
	{
		std::lock_guard<std::mutex> guard(lock);
		EnsureLoaded(context);
		for (auto &entry : tables) {
			states.push_back(entry.second);
		}
	}
	for (auto &state : states) {
		auto resolved = transaction.resolved.find(state.get());
		if (resolved != transaction.resolved.end()) {
			input.Add(*resolved->second);
			continue;
		}
		std::lock_guard<std::mutex> guard(state->lock);
		input.Add(CurrentEntry(context, *state));
	}
}

void CheckWritable(const UCDatabase &database) {
	if (database.read_only) {
		throw InvalidInputException("Can not create a table in a read only Unity Catalog");
	}
}

auto UCSchema::PlanCreateTableAs(ModifyPlanInput &input) -> void {
	CheckWritable(GetUCDatabase());
	input.GetTransaction().Cast<UCTransaction>().creating_as = true;
}

std::string CreateTableSql(VirtualSchemaEntry::TableCreateInput &input, const std::string &target,
                           const std::vector<std::pair<std::string, std::string>> &options) {
	std::string columns;
	for (idx_t i = 0; i < input.GetColumnCount(); i++) {
		columns += (i ? ", " : "");
		columns += SqlIdentifier(std::string(input.GetColumnName(i))) + " " + input.GetColumnType(i).ToText();
		if (auto generated = input.GetColumnGenerated(i)) {
			columns += " GENERATED ALWAYS AS (" + std::string(*generated) + ")";
		}
		if (auto default_value = input.GetColumnDefault(i)) {
			columns += " DEFAULT " + std::string(*default_value);
		}
		if (input.IsColumnNotNull(i)) {
			columns += " NOT NULL";
		}
	}
	for (idx_t i = 0; i < input.GetConstraintCount(); i++) {
		columns += ", " + std::string(input.GetConstraint(i));
	}
	auto sql = "CREATE TABLE " + target + " (" + columns + ")";
	auto partitions = input.GetKeys(TableClause::PARTITIONED_BY);
	if (!partitions.empty()) {
		std::string keys;
		for (auto &key : partitions) {
			keys += (keys.empty() ? "" : ", ") + key;
		}
		sql += " PARTITIONED BY (" + keys + ")";
	}
	if (!options.empty()) {
		std::string with;
		for (auto &option : options) {
			with += (with.empty() ? "" : ", ") + SqlString(option.first) + " = " + SqlString(option.second);
		}
		sql += " WITH (" + with + ")";
	}
	return sql;
}

//! Attaches `location` as `attach_options`, runs CREATE TABLE there and reads back the version 0 it wrote. The
//! attachment is gone again when this returns, whichever way it returns.
UCCommittedTable WriteVersionZero(Context &context, VirtualSchemaEntry::TableCreateInput &input,
                                  const std::string &attach_name, const std::string &location,
                                  const std::string &attach_options,
                                  const std::vector<std::pair<std::string, std::string>> &options) {
	auto table_name = std::string(input.GetName());
	context.AutoloadExtension("delta");
	auto connection = context.Connect();
	connection
	    .Execute("ATTACH " + SqlString(location) + " AS " + SqlIdentifier(attach_name) + " (" + attach_options + ")")
	    .Drain();
	UCCommittedTable committed;
	try {
		auto target = SqlIdentifier(attach_name) + ".main." + SqlIdentifier(table_name);
		connection.Execute(CreateTableSql(input, target, options)).Drain();
		committed = ReadCommittedTable(context, table_name, location);
	} catch (...) {
		try {
			connection.Execute("DETACH DATABASE IF EXISTS " + SqlIdentifier(attach_name)).Drain();
		} catch (std::exception &ex) {
			UCLog(context, LogLevel::LOG_WARNING,
			      "CreateTable " + table_name + " could not detach the database it wrote through: " + ex.what());
		}
		throw;
	}
	connection.Execute("DETACH DATABASE IF EXISTS " + SqlIdentifier(attach_name)).Drain();
	return committed;
}

bool IsAlreadyExists(const std::exception &ex) {
	auto error = dynamic_cast<const Exception *>(&ex);
	return error && error->GetCode() == DUCKDB_V2_ERROR_DATABASE_CATALOG &&
	       std::string(ex.what()).find("already exists") != std::string::npos;
}

//! The `path` of every `add` action of a version 0, as the log spells it: relative to the table, URI-encoded
std::vector<std::string> ReadAddPaths(Context &context, const std::string &version_zero) {
	std::vector<std::string> result;
	auto contents = ReadFile(context, version_zero);
	size_t start = 0;
	while (start < contents.size()) {
		auto end = contents.find('\n', start);
		if (end == std::string::npos) {
			end = contents.size();
		}
		auto line = contents.substr(start, end - start);
		start = end + 1;
		if (line.find_first_not_of(" \t\r") == std::string::npos) {
			continue;
		}
		auto doc = yyjson_read(line.c_str(), line.size(), YYJSON_READ_NOFLAG);
		if (!doc) {
			throw IOException("Could not read the committed Delta log at " + version_zero);
		}
		auto add = yyjson_obj_get(yyjson_doc_get_root(doc), "add");
		auto path = add ? yyjson_obj_get(add, "path") : nullptr;
		if (path && yyjson_is_str(path)) {
			result.emplace_back(yyjson_get_str(path));
		}
		yyjson_doc_free(doc);
	}
	return result;
}

std::string UrlDecode(const std::string &text) {
	std::string result;
	for (size_t i = 0; i < text.size(); i++) {
		if (text[i] == '%' && i + 2 < text.size() && isxdigit(static_cast<unsigned char>(text[i + 1])) &&
		    isxdigit(static_cast<unsigned char>(text[i + 2]))) {
			result += static_cast<char>(std::stoi(text.substr(i + 1, 2), nullptr, 16));
			i += 2;
		} else {
			result += text[i];
		}
	}
	return result;
}

//! Removes `directory` if it is a local directory holding nothing. Best effort.
void TryRemoveEmptyDirectory(Context &context, const std::string &directory) {
	try {
		auto fs = context.GetFileSystem();
		if (fs.Stat(directory) && fs.List(directory).GetEntryCount() == 0) {
			fs.RemoveDirectory(directory);
		}
	} catch (std::exception &ex) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "CreateTable could not remove the empty directory " + directory + ": " + ex.what());
	}
}

void KeepUnregisteredVersionZero(Context &context, const std::string &qualified_name, const std::string &location,
                                 const std::string &why) {
	UCLog(context, LogLevel::LOG_WARNING,
	      "CreateTable " + qualified_name + " kept the Delta table it committed at " + location + " (" + why +
	          "); remove the location, or register it as an EXTERNAL table, before creating there again");
}

std::string UCSchema::RegisteredAt(Context &context, const std::string &location) {
	auto &database = GetUCDatabase();
	try {
		for (auto &schema : api::GetSchemas(context, database.catalog_name, database.credentials)) {
			for (auto &table :
			     api::GetTables(context, database.catalog_name, schema.schema_name, database.credentials)) {
				if (!table.storage_location.empty() &&
				    RTrimSlash(NormalizeLocation(table.storage_location)) == location) {
					return schema.schema_name + "." + table.name;
				}
			}
		}
	} catch (std::exception &ex) {
		return std::string("unknown: the catalog could not be listed: ") + ex.what();
	}
	return std::string();
}

void UCSchema::RegisterExternalTable(Context &context, const UCCommittedTable &committed, bool created_directory) {
	auto &database = GetUCDatabase();
	auto qualified_name = database.catalog_name + "." + name + "." + committed.name;
	auto &location = committed.location;
	try {
		api::CreateTable(context, database.catalog_name, name, committed, "EXTERNAL", database.credentials);
		return;
	} catch (std::exception &ex) {
		if (!IsAlreadyExists(ex)) {
			// A lost or unclear reply may hide a registration that went through; a refusal of the location (it overlaps
			// managed storage) leaves open whether UC owns it
			auto owner = RegisteredAt(context, location);
			if (owner == name + "." + committed.name) {
				UCLog(context, LogLevel::LOG_WARNING,
				      "api.CreateTable " + qualified_name +
				          " reported an error but the table is registered as written; treating it as created: " +
				          ex.what());
				return;
			}
			KeepUnregisteredVersionZero(context, qualified_name, location, ex.what());
			throw;
		}
		// UC refused the name, so the registration did not land: the version 0 goes unless a table owns the location
		auto owner = RegisteredAt(context, location);
		if (!owner.empty()) {
			KeepUnregisteredVersionZero(context, qualified_name, location, "a table is registered there: " + owner);
			throw;
		}
		auto log_dir = location + "/_delta_log";
		try {
			auto fs = context.GetFileSystem();
			idx_t removed = 0;
			auto version_zero = log_dir + "/00000000000000000000.json";
			if (fs.Exists(version_zero)) {
				for (auto &path : ReadAddPaths(context, version_zero)) {
					auto decoded = UrlDecode(path);
					if (StartsWith(decoded, "/") || decoded.find("://") != std::string::npos ||
					    NormalizeLocation(location + "/" + decoded).rfind(location + "/", 0) != 0) {
						continue;
					}
					removed += fs.Remove(location + "/" + decoded) ? 1 : 0;
				}
			}
			for (auto &file : fs.Glob(log_dir + "/00000000000000000000.*")) {
				fs.Remove(file);
			}
			if (IsLocalLocation(location)) {
				TryRemoveEmptyDirectory(context, log_dir);
				if (created_directory) {
					TryRemoveEmptyDirectory(context, location);
				}
			}
			UCLog(context, LogLevel::LOG_DEBUG,
			      "CreateTable " + qualified_name + " removed the unregistered version 0 at " + log_dir + " and " +
			          std::to_string(removed) + " data files");
		} catch (std::exception &cleanup) {
			UCLog(context, LogLevel::LOG_WARNING,
			      "CreateTable " + qualified_name + " could not remove the version 0 it wrote at " + log_dir +
			          ", which blocks any later create there: " + cleanup.what());
		}
		Invalidate();
		throw;
	}
}

UCTableEntry &UCSchema::CreateNewTable(Context &context, UCTransaction &transaction, TableCreateInput &input) {
	auto &database = GetUCDatabase();
	auto table_name = std::string(input.GetName());
	std::optional<std::string> location;
	// Delta's table properties come from what UC asks for, never from the statement
	std::vector<std::pair<std::string, std::string>> options;
	for (auto &option : input.GetOptions()) {
		if (Lower(option.first) != "location") {
			throw CatalogError("Unrecognized option \"" + option.first + "\" for a table in a " + CATALOG_TYPE +
			                   " catalog; CREATE TABLE takes \"location\", which asks for an external table");
		}
		if (option.second.IsNull()) {
			throw BinderException("NULL is not a valid CREATE TABLE location");
		}
		auto text = option.second.ToText();
		// UC would resolve a relative path against its own working directory, which no client can read
		if (!StartsWith(text, "/") && text.find("://") == std::string::npos) {
			throw BinderException("CREATE TABLE location must be an absolute path or a URI, found '" + text + "'");
		}
		location = RTrimSlash(NormalizeLocation(text));
	}
	auto set_option = [&](const std::string &key, const std::string &value) {
		for (auto &option : options) {
			if (option.first == key) {
				option.second = value;
				return;
			}
		}
		options.emplace_back(key, value);
	};
	auto attach_options = "TYPE delta, CHILD_CATALOG_MODE true, INTERNAL_TABLE_NAME " + SqlString(table_name);
	if (location) {
		// EXTERNAL: version 0 is written before UC hears of the table, so a taken name is checked first
		if (api::TableExists(context, database.catalog_name, name, table_name, database.credentials)) {
			Invalidate();
			throw CatalogError("Table with name \"" + table_name + "\" already exists!");
		}
		if (!context.GetFileSystem().Glob(*location + "/_delta_log/*").empty()) {
			throw CatalogError("CREATE TABLE " + database.catalog_name + "." + name + "." + table_name + ": '" +
			                   *location +
			                   "' already holds a Delta table (its _delta_log has files); choose another "
			                   "location");
		}
		auto created_directory = IsLocalLocation(*location) && !context.GetFileSystem().Stat(*location);
		auto committed =
		    WriteVersionZero(context, input, database.NextCreateName(), *location, attach_options, options);
		RegisterExternalTable(context, committed, created_directory);
	} else {
		// MANAGED: UC allocates the location and the table id, and says what the table has to be
		auto staging = api::CreateStagingTable(context, database.catalog_name, name, table_name, database.credentials);
		UCLog(context, LogLevel::LOG_DEBUG,
		      "CreateTable " + table_name + " staged table " + staging.table_id + " at " + staging.location);
		if (!IsLocalLocation(staging.location)) {
			auto credentials = api::GetStagingTableCredentials(context, staging.table_id, database.credentials);
			ApplyVendedCredentials(context, "__internal_uc_" + staging.table_id, staging.location, credentials,
			                       database.credentials.aws_region);
		}
		// Suggestions kernel accepts, then what UC requires (winning over a suggestion of the same key), and its
		// protocol features as `delta.feature.<name> = supported`
		for (auto &property : staging.suggested_properties) {
			if (CreatableDeltaProperty(property.first)) {
				set_option(property.first, property.second);
			}
		}
		for (auto &property : staging.required_properties) {
			set_option(property.first, property.second);
		}
		for (auto features : {&staging.reader_features, &staging.writer_features}) {
			for (auto &feature : *features) {
				set_option("delta.feature." + feature, "supported");
			}
		}
		attach_options += ", UNITY_TABLE_ID " + SqlString(staging.table_id) + ", PARENT_CATALOG " +
		                  SqlString(database.attach_name) + ", PARENT_CATALOG_SCHEMA " + SqlString(name) +
		                  ", PARENT_COMMIT true";
		auto committed = WriteVersionZero(context, input, "__unity_catalog_internal_create_" + staging.table_id,
		                                  RTrimSlash(staging.location), attach_options, options);
		api::CreateTable(context, database.catalog_name, name, committed, "MANAGED", database.credentials);
	}
	Invalidate();
	auto state = FindState(context, table_name);
	if (!state) {
		throw IOException("CREATE TABLE registered '" + table_name + "' with Unity Catalog, which does not list it");
	}
	return Resolve(context, transaction, *state);
}

auto UCSchema::CreateTable(TableCreateInput &input) -> VirtualTableEntry & {
	auto &context = input.GetContext();
	auto &transaction = input.GetTransaction().Cast<UCTransaction>();
	CheckWritable(GetUCDatabase());
	auto creating_as = transaction.creating_as;
	transaction.creating_as = false;
	if (input.IsReplace()) {
		throw NotImplementedException(creating_as ? "CREATE OR REPLACE TABLE ... AS is not supported for tables in a "
		                                            "Unity Catalog catalog"
		                                          : "REPLACE ON CONFLICT in CreateTable");
	}
	auto &entry = CreateNewTable(context, transaction, input);
	if (creating_as) {
		transaction.created_as = &entry;
		transaction.created_as_types.clear();
		for (idx_t i = 0; i < input.GetColumnCount(); i++) {
			transaction.created_as_types.push_back(input.GetColumnType(i));
		}
	}
	return entry;
}

//===--------------------------------------------------------------------===//
// Lookups for the functions
//===--------------------------------------------------------------------===//
UCDatabase *FindUCDatabase(Context &context, const std::string &name) {
	auto database = VirtualCatalog::FindDatabase(context, CATALOG_TYPE, name);
	return database ? &database->Cast<UCDatabase>() : nullptr;
}

//===--------------------------------------------------------------------===//
// __uc_commit_staged
//===--------------------------------------------------------------------===//
constexpr const char *COMMIT_PARAMETERS[] = {"catalog_name",
                                             "schema_name",
                                             "table_name",
                                             "table_id",
                                             "version",
                                             "staged_commit_path",
                                             "staged_commit_size",
                                             "staged_commit_timestamp",
                                             "file_modification_time"};

struct CommitData {
	std::string catalog_name;
	std::string schema_name;
	std::string table_name;
	std::string table_id;
	UCCommit commit;
};

struct OnceState {
	bool finished = false;
};

void OnceInit(TableFunction::InitGlobalInput &input) {
	input.SetGlobalState<OnceState>();
}

void CommitBind(TableFunction::BindInput &input) {
	std::vector<Value> args;
	for (auto parameter : COMMIT_PARAMETERS) {
		auto index = input.FindArg(parameter);
		if (!index) {
			throw InvalidInputException(std::string(COMMIT_FUNCTION) + ": '" + parameter + "' is required");
		}
		auto value = input.GetConstantArgument(*index);
		if (value.IsNull()) {
			throw InvalidInputException(std::string(COMMIT_FUNCTION) + ": '" + parameter + "' is required");
		}
		args.push_back(std::move(value));
	}
	CommitData data;
	data.catalog_name = args[0].ToText();
	data.schema_name = args[1].ToText();
	data.table_name = args[2].ToText();
	data.table_id = args[3].ToText();
	data.commit.version = args[4].Get<int64_t>();
	auto path = args[5].ToText();
	auto slash = path.find_last_of("/\\");
	data.commit.file_name = slash == std::string::npos ? path : path.substr(slash + 1);
	data.commit.file_size = args[6].Get<int64_t>();
	data.commit.timestamp = args[7].Get<int64_t>();
	data.commit.file_modification_timestamp = args[8].Get<int64_t>();
	input.AddResultColumn("ratified", input.GetContext().GetFactory().ParseType("BOOLEAN"));
	input.SetBindData<CommitData>(std::move(data));
}

void CommitExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<OnceState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	if (state.finished) {
		vector.SetSize(0);
		return;
	}
	state.finished = true;
	auto &data = input.GetBindData<CommitData>();
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto database = FindUCDatabase(context, data.catalog_name);
	if (!database) {
		throw InvalidInputException(std::string(COMMIT_FUNCTION) + ": no Unity Catalog is attached as \"" +
		                            data.catalog_name + "\"");
	}
	auto schema = database->GetSchema(context, data.schema_name);
	auto table_state = schema ? schema->FindState(context, data.table_name) : nullptr;
	if (!table_state) {
		throw CatalogError(std::string(COMMIT_FUNCTION) + ": Unity Catalog \"" + data.catalog_name +
		                   "\" has no table " + data.schema_name + "." + data.table_name);
	}
	std::string etag;
	std::optional<int64_t> backfilled;
	{
		std::lock_guard<std::mutex> guard(table_state->lock);
		if (table_state->table.table_id != data.table_id) {
			throw CatalogError(std::string(COMMIT_FUNCTION) + ": table " + data.schema_name + "." + data.table_name +
			                   " has id " + table_state->table.table_id + ", not " + data.table_id);
		}
		etag = table_state->etag;
		backfilled = table_state->backfilled_version;
	}
	auto &table = table_state->table;
	auto new_etag = api::UpdateTable(context, table.catalog_name, table.schema_name, table.name, table.table_id, etag,
	                                 database->credentials, data.commit, backfilled);
	vector.SetSize(1);
	if (!new_etag) {
		vector.SetValue(0, Value::CreateNull(factory, factory.ParseType("BOOLEAN")));
		return;
	}
	{
		std::lock_guard<std::mutex> guard(table_state->lock);
		table_state->etag = *new_etag;
		table_state->dirty = true;
	}
	vector.SetValue(0, Value::Create(factory, true));
}

//===--------------------------------------------------------------------===//
// unity_catalog_checkpoint_table
//===--------------------------------------------------------------------===//
struct CheckpointData {
	std::string table_name;
	bool force = false;
};

//! Splits a possibly quoted `a.b.c` into its parts
std::vector<std::string> SplitQualifiedName(const std::string &text) {
	std::vector<std::string> parts;
	std::string current;
	bool quoted = false;
	for (size_t i = 0; i < text.size(); i++) {
		auto c = text[i];
		if (c == '"') {
			if (quoted && i + 1 < text.size() && text[i + 1] == '"') {
				current += '"';
				i++;
			} else {
				quoted = !quoted;
			}
		} else if (c == '.' && !quoted) {
			parts.push_back(current);
			current.clear();
		} else {
			current += c;
		}
	}
	parts.push_back(current);
	return parts;
}

template <bool FORCE>
void CheckpointBind(TableFunction::BindInput &input) {
	CheckpointData data;
	data.table_name = ValueText(input.GetConstantArgument(0));
	data.force = FORCE;
	input.AddResultColumn("Success", input.GetContext().GetFactory().ParseType("BOOLEAN"));
	input.SetBindData<CheckpointData>(std::move(data));
}

void CheckpointExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<OnceState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	if (state.finished) {
		vector.SetSize(0);
		return;
	}
	state.finished = true;
	auto &data = input.GetBindData<CheckpointData>();
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	auto parts = SplitQualifiedName(data.table_name);
	if (parts.size() > 3) {
		throw InvalidInputException("Invalid table name: '" + data.table_name + "'");
	}
	std::string catalog, schema_name;
	auto table_name = parts.back();
	if (parts.size() >= 2) {
		schema_name = parts[parts.size() - 2];
	}
	if (parts.size() == 3) {
		catalog = parts[0];
	}
	if (catalog.empty() || schema_name.empty()) {
		// The first entry of the search path the session's `USE` set, which names no catalog before any `USE`
		auto rows = FetchAll(context.ConnectInTransaction().Execute("SELECT current_setting('search_path')"));
		auto path = rows.empty() ? std::string() : ValueText(rows[0][0]);
		bool quoted = false;
		for (size_t i = 0; i < path.size(); i++) {
			if (path[i] == '"') {
				quoted = !quoted;
			} else if (path[i] == ',' && !quoted) {
				path = path.substr(0, i);
				break;
			}
		}
		std::vector<std::string> entry;
		if (!path.empty()) {
			entry = SplitQualifiedName(path);
		}
		std::string default_catalog, default_schema;
		if (entry.size() == 1) {
			default_schema = entry[0];
		} else if (entry.size() >= 2) {
			default_catalog = entry[0];
			default_schema = entry[1];
		}
		if (catalog.empty()) {
			catalog = default_catalog;
		}
		if (schema_name.empty()) {
			schema_name = default_schema;
		}
	}
	if (catalog.empty()) {
		throw InvalidInputException(
		    "No catalog specified and no default catalog set (use 'USE <catalog>' or provide fully-qualified name)");
	}
	if (schema_name.empty()) {
		throw InvalidInputException(
		    "No schema specified and no default schema set (use 'USE <catalog>.<schema>' or provide qualified name)");
	}
	if (table_name.empty()) {
		throw InvalidInputException("Table name must not be empty");
	}
	auto database = FindUCDatabase(context, catalog);
	if (!database) {
		throw InvalidInputException("Catalog not a Unity Catalog: '" + catalog + "'");
	}
	if (schema_name == DEFAULT_SCHEMA && !database->default_schema.empty()) {
		schema_name = database->default_schema;
	}
	auto schema = database->GetSchema(context, schema_name);
	auto table_state = schema ? schema->FindState(context, table_name) : nullptr;
	if (!table_state) {
		throw InvalidInputException("Unity Catalog table not found: '" + catalog + "." + schema_name + "." +
		                            table_name + "'");
	}
	auto &transaction = database->GetTransaction(context, false).Cast<UCTransaction>();
	auto &entry = schema->Resolve(context, transaction, *table_state);
	RunDetached(context, std::string(data.force ? "FORCE CHECKPOINT " : "CHECKPOINT ") + SqlIdentifier(entry.hidden));
	vector.SetSize(1);
	vector.SetValue(0, Value::Create(factory, true));
}

//===--------------------------------------------------------------------===//
// Secrets
//===--------------------------------------------------------------------===//
void CreateUCSecret(SecretFunction::CreateInput &input) {
	auto &in = input.GetInput();
	auto &out = input.GetOutput();
	for (auto key : {"token", "endpoint", "aws_region"}) {
		if (auto value = in.GetValue(key)) {
			out.SetValue(key, *value);
		}
	}
	out.AddRedactedKey("token");
}

} // namespace

void RegisterCatalog(Extension &extension, Factory &factory) {
	auto varchar = factory.ParseType("VARCHAR");
	for (auto type : {"unity_catalog", "uc"}) {
		auto secret = SecretFunction::Create(factory);
		secret.SetType(type).SetProvider("config").SetDefault();
		for (auto name : {"token", "endpoint", "aws_region"}) {
			secret.AddNamedParameter(name, varchar);
		}
		secret.SetCreateCallback(CreateUCSecret);
		extension.Register(secret);
	}
	// `TYPE uc_catalog`, the old name, attaches through DuckDB's extension alias of it
	auto catalog = VirtualCatalog::Create<UCDatabase>(factory, CATALOG_TYPE);
	catalog.SetTimeTravel(true);
	catalog.SetTableClauseSupported(TableClause::PARTITIONED_BY).SetTableClauseSupported(TableClause::WITH_OPTIONS);
	extension.Register(catalog);
}

void RegisterCommitFunction(Extension &extension, Factory &factory) {
	auto function = TableFunction::Create(factory);
	function.SetName(COMMIT_FUNCTION);
	function.WithSignature([&](FunctionSignature &signature) {
		auto varchar = factory.ParseType("VARCHAR");
		auto bigint = factory.ParseType("BIGINT");
		for (idx_t i = 0; i < sizeof(COMMIT_PARAMETERS) / sizeof(COMMIT_PARAMETERS[0]); i++) {
			// The first four name the table, the rest describe the commit
			signature.AddParameter(COMMIT_PARAMETERS[i], (i < 4 || i == 5) ? varchar : bigint,
			                       FunctionParameterKind::NAMED_ONLY);
		}
	});
	function.SetBindCallback(CommitBind);
	function.SetInitGlobalCallback(OnceInit);
	function.SetExecCallback(CommitExec);
	extension.Register(function);
}

void RegisterCheckpointFunctions(Extension &extension, Factory &factory) {
	for (auto force : {false, true}) {
		auto function = TableFunction::Create(factory);
		function.SetName(force ? "unity_catalog_force_checkpoint_table" : "unity_catalog_checkpoint_table");
		function.WithSignature([&](FunctionSignature &signature) {
			signature.AddParameter("table_name", factory.ParseType("VARCHAR"), FunctionParameterKind::POSITIONAL_ONLY);
		});
		function.SetBindCallback(force ? CheckpointBind<true> : CheckpointBind<false>);
		function.SetInitGlobalCallback(OnceInit);
		function.SetExecCallback(CheckpointExec);
		extension.Register(function);
	}
}

} // namespace uc_v2
