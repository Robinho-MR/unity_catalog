//===----------------------------------------------------------------------===//
// Scans planned through Iceberg REST: the /plan endpoint lists the data files and their deletes, and read_parquet reads
// them. Also the deletion vector decoder the deletes of a planned scan are read with.
//===----------------------------------------------------------------------===//
#include "uc_v2.hpp"

#include "roaring/roaring.hh"
#include "yyjson.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <set>
#include <thread>

namespace uc_v2 {

using namespace duckdb_yyjson; // NOLINT

//===--------------------------------------------------------------------===// The gate
//===--------------------------------------------------------------------===//
namespace {
//! How long a failed /plan keeps scans of an attachment off the endpoint
constexpr auto SCAN_PLAN_RE_PROBE = std::chrono::minutes(15);
} // namespace

bool ScanPlanGate::ShouldTry() {
	std::lock_guard<std::mutex> guard(lock);
	if (unavailable && std::chrono::steady_clock::now() - since >= SCAN_PLAN_RE_PROBE) {
		unavailable = false;
	}
	return !unavailable;
}

void ScanPlanGate::MarkAvailable() {
	std::lock_guard<std::mutex> guard(lock);
	unavailable = false;
}

void ScanPlanGate::MarkUnavailable() {
	std::lock_guard<std::mutex> guard(lock);
	unavailable = true;
	since = std::chrono::steady_clock::now();
}

namespace {

//===--------------------------------------------------------------------===// JSON
//===--------------------------------------------------------------------===//
struct Json {
	explicit Json(const std::string &text) : doc(yyjson_read(text.c_str(), text.size(), 0)) {
	}
	~Json() {
		if (doc) {
			yyjson_doc_free(doc);
		}
	}
	Json(const Json &) = delete;
	Json &operator=(const Json &) = delete;

	yyjson_val *Root() const {
		return doc ? yyjson_doc_get_root(doc) : nullptr;
	}

	yyjson_doc *doc;
};

std::string JsonQuote(const std::string &text) {
	std::string result = "\"";
	for (char c : text) {
		switch (c) {
		case '"':
			result += "\\\"";
			break;
		case '\\':
			result += "\\\\";
			break;
		case '\n':
			result += "\\n";
			break;
		case '\r':
			result += "\\r";
			break;
		case '\t':
			result += "\\t";
			break;
		default:
			if (static_cast<unsigned char>(c) < 0x20) {
				char escaped[8];
				snprintf(escaped, sizeof(escaped), "\\u%04x", static_cast<unsigned>(c));
				result += escaped;
			} else {
				result += c;
			}
		}
	}
	return result + "\"";
}

std::string JsonText(yyjson_val *obj, const char *key) {
	auto val = obj ? yyjson_obj_get(obj, key) : nullptr;
	return val && yyjson_is_str(val) ? std::string(yyjson_get_str(val), yyjson_get_len(val)) : std::string();
}

std::optional<int64_t> JsonInt(yyjson_val *obj, const char *key) {
	auto val = obj ? yyjson_obj_get(obj, key) : nullptr;
	if (!val || !yyjson_is_num(val)) {
		return std::nullopt;
	}
	return yyjson_is_real(val) ? static_cast<int64_t>(yyjson_get_real(val)) : yyjson_get_sint(val);
}

//===--------------------------------------------------------------------===// The /plan API
//===--------------------------------------------------------------------===//
enum class PlanStatus : uint8_t { UNKNOWN, COMPLETED, SUBMITTED, FAILED, CANCELLED };

const char *PlanStatusText(PlanStatus status) {
	switch (status) {
	case PlanStatus::COMPLETED:
		return "completed";
	case PlanStatus::SUBMITTED:
		return "submitted";
	case PlanStatus::FAILED:
		return "failed";
	case PlanStatus::CANCELLED:
		return "cancelled";
	default:
		return "unknown";
	}
}

struct PlanDeleteFile {
	std::string path;
	std::string format;
	bool equality = false;
	std::optional<int64_t> content_offset;
	std::optional<int64_t> content_size;
};

struct PlanFile {
	std::string path;
	std::string format;
	std::vector<PlanDeleteFile> deletes;
};

struct PlanResult {
	PlanStatus status = PlanStatus::UNKNOWN;
	std::string plan_id;
	std::string error_message;
	std::string error_type;
	std::vector<PlanFile> files;
	idx_t delete_file_count = 0;
	std::vector<std::string> plan_tasks;
	std::vector<std::pair<std::string, std::map<std::string, std::string>>> credentials;
};

struct PlanTarget {
	std::string endpoint;
	std::string token;
	std::string catalog;
	std::string schema;
	std::string table;

	std::string TableUrl() const {
		return endpoint + "/v1/catalogs/" + catalog + "/namespaces/" + schema + "/tables/" + table;
	}
	std::string Name() const {
		return catalog + "." + schema + "." + table;
	}
};

//! The ScanTasks fields of a response: its files, with the delete files they reference, its plan tasks and its storage
//! credentials
void ParseScanTasks(yyjson_val *root, PlanResult &result) {
	std::vector<PlanDeleteFile> deletes;
	size_t idx, max;
	yyjson_val *val;
	yyjson_arr_foreach(yyjson_obj_get(root, "delete-files"), idx, max, val) {
		PlanDeleteFile file;
		file.path = JsonText(val, "file-path");
		auto content = JsonText(val, "content");
		if (content == "equality-deletes") {
			file.equality = true;
		} else if (content != "position-deletes") {
			throw IOException("scan-plan: delete file '" + file.path + "' has unknown content discriminator '" +
			                  content +
			                  "' (expected 'position-deletes' or 'equality-deletes'); the server response is "
			                  "malformed");
		}
		file.format = Lower(JsonText(val, "file-format"));
		file.content_offset = JsonInt(val, "content-offset");
		file.content_size = JsonInt(val, "content-size-in-bytes");
		deletes.push_back(std::move(file));
	}
	result.delete_file_count += deletes.size();
	yyjson_arr_foreach(yyjson_obj_get(root, "file-scan-tasks"), idx, max, val) {
		auto data_file = yyjson_obj_get(val, "data-file");
		PlanFile file;
		file.path = JsonText(data_file, "file-path");
		file.format = Lower(JsonText(data_file, "file-format"));
		size_t ref_idx, ref_max;
		yyjson_val *ref;
		yyjson_arr_foreach(yyjson_obj_get(val, "delete-file-references"), ref_idx, ref_max, ref) {
			auto index = yyjson_get_uint(ref);
			if (index >= deletes.size()) {
				throw IOException("scan-plan: file-scan-task for '" + file.path + "' references delete-file index " +
				                  std::to_string(index) + ", but the response only carries " +
				                  std::to_string(deletes.size()) + " delete file(s); the server response is malformed");
			}
			file.deletes.push_back(deletes[index]);
		}
		result.files.push_back(std::move(file));
	}
	yyjson_arr_foreach(yyjson_obj_get(root, "plan-tasks"), idx, max, val) {
		if (yyjson_is_str(val)) {
			result.plan_tasks.emplace_back(yyjson_get_str(val));
		}
	}
	yyjson_arr_foreach(yyjson_obj_get(root, "storage-credentials"), idx, max, val) {
		std::map<std::string, std::string> config;
		size_t cfg_idx, cfg_max;
		yyjson_val *key, *cfg_val;
		yyjson_obj_foreach(yyjson_obj_get(val, "config"), cfg_idx, cfg_max, key, cfg_val) {
			if (yyjson_is_str(cfg_val)) {
				config.emplace(yyjson_get_str(key), yyjson_get_str(cfg_val));
			}
		}
		result.credentials.emplace_back(JsonText(val, "prefix"), std::move(config));
	}
}

PlanResult ParsePlanResponse(const std::string &body) {
	Json doc(body);
	auto root = doc.Root();
	if (!root || !yyjson_is_obj(root)) {
		throw IOException("Failed to parse scan plan response");
	}
	PlanResult result;
	auto status = Lower(JsonText(root, "status"));
	if (status == "completed") {
		result.status = PlanStatus::COMPLETED;
	} else if (status == "submitted") {
		result.status = PlanStatus::SUBMITTED;
	} else if (status == "failed") {
		result.status = PlanStatus::FAILED;
	} else if (status == "cancelled") {
		result.status = PlanStatus::CANCELLED;
	}
	result.plan_id = JsonText(root, "plan-id");
	if (result.status == PlanStatus::FAILED) {
		auto error = yyjson_obj_get(root, "error");
		result.error_message = JsonText(error, "message");
		result.error_type = JsonText(error, "type");
	}
	if (result.status == PlanStatus::COMPLETED) {
		ParseScanTasks(root, result);
	}
	return result;
}

//! The Retry-After delay in milliseconds, or -1 when absent or not a number of seconds
int64_t RetryAfterMs(const HttpResponse &response) {
	for (auto &header : response.headers) {
		if (Lower(header.first) != "retry-after") {
			continue;
		}
		try {
			auto seconds = std::stoll(header.second);
			return seconds >= 0 ? seconds * 1000 : -1;
		} catch (std::exception &) {
			return -1;
		}
	}
	return -1;
}

std::string DescribePlan(const PlanResult &result) {
	return std::string("status=") + PlanStatusText(result.status) + " plan_id=" + result.plan_id +
	       " inline=" + std::to_string(result.files.size()) +
	       " plan_tasks=" + std::to_string(result.plan_tasks.size()) +
	       " delete=" + std::to_string(result.delete_file_count) +
	       (result.error_message.empty() ? std::string() : " error=" + result.error_message);
}

//! Best effort DELETE of a plan that is abandoned, so the server can release it. Never throws.
void CancelPlan(Context &context, const PlanTarget &target, const std::string &plan_id) {
	if (plan_id.empty()) {
		return;
	}
	UCLog(context, LogLevel::LOG_DEBUG, "api-irc.CancelPlan plan_id=" + plan_id);
	try {
		api::Send(context, HttpMethod::HTTP_DELETE, target.TableUrl() + "/plan/" + plan_id, target.token);
	} catch (std::exception &ex) {
		UCLog(context, LogLevel::LOG_WARNING,
		      "api-irc.CancelPlan plan_id=" + plan_id + " cleanup DELETE failed: " + ex.what());
	} catch (...) {
	}
}

//! POST /plan, then polls until the plan reaches a terminal status
PlanResult PlanTableScan(Context &context, const PlanTarget &target, const std::string &filter_json) {
	// case-sensitive false: DuckDB's identifiers are case-insensitive, and Databricks requires it
	auto body = filter_json.empty() ? std::string("{\"case-sensitive\":false}")
	                                : "{\"case-sensitive\":false,\"filter\":" + filter_json + "}";
	UCLog(context, LogLevel::LOG_DEBUG,
	      "api-irc.PlanTableScan " + target.Name() + " filter=" + (filter_json.empty() ? "(none)" : filter_json));
	auto response = api::Send(context, HttpMethod::HTTP_POST, target.TableUrl() + "/plan", target.token, body);
	auto retry_after_ms = RetryAfterMs(response);
	auto result = ParsePlanResponse(response.body);
	UCLog(context, LogLevel::LOG_DEBUG, "api-irc.PlanTableScan " + target.Name() + " -> " + DescribePlan(result));
	// No iteration cap, a wall-clock budget against a wedged server; each sleep honors Retry-After, else backs off, and
	// is chunked so that a cancel lands quickly
	constexpr int64_t POLL_BUDGET_MS = 5 * 60 * 1000;
	constexpr int64_t POLL_MIN_SLEEP_MS = 100;
	constexpr int64_t POLL_MAX_SLEEP_MS = 1000;
	constexpr int64_t POLL_MAX_RETRY_AFTER_MS = 60 * 1000;
	int64_t backoff_ms = POLL_MIN_SLEEP_MS;
	int64_t elapsed_ms = 0;
	try {
		while (result.status == PlanStatus::SUBMITTED) {
			if (elapsed_ms >= POLL_BUDGET_MS) {
				throw IOException("scan-plan: planning for '" + target.Name() + "' (plan_id=" + result.plan_id +
				                  ") did not reach a terminal status within " + std::to_string(POLL_BUDGET_MS / 1000) +
				                  " s");
			}
			auto sleep_ms = retry_after_ms >= 0 ? retry_after_ms : backoff_ms;
			sleep_ms = std::min(std::max(sleep_ms, POLL_MIN_SLEEP_MS), POLL_MAX_RETRY_AFTER_MS);
			for (int64_t slept = 0; slept < sleep_ms; slept += POLL_MIN_SLEEP_MS) {
				context.InterruptCheck();
				std::this_thread::sleep_for(std::chrono::milliseconds(std::min(POLL_MIN_SLEEP_MS, sleep_ms - slept)));
			}
			context.InterruptCheck();
			elapsed_ms += sleep_ms;
			UCLog(context, LogLevel::LOG_DEBUG, "api-irc.FetchPlanningResult plan_id=" + result.plan_id);
			auto poll =
			    api::Send(context, HttpMethod::HTTP_GET, target.TableUrl() + "/plan/" + result.plan_id, target.token);
			retry_after_ms = RetryAfterMs(poll);
			auto plan_id = result.plan_id;
			result = ParsePlanResponse(poll.body);
			if (result.plan_id.empty()) {
				result.plan_id = plan_id;
			}
			UCLog(context, LogLevel::LOG_DEBUG,
			      "api-irc.FetchPlanningResult plan_id=" + plan_id + " -> " + DescribePlan(result));
			backoff_ms = std::min(backoff_ms * 2, POLL_MAX_SLEEP_MS);
		}
	} catch (...) {
		CancelPlan(context, target, result.plan_id);
		throw;
	}
	return result;
}

//! POST /tasks: the files of a plan task, which may hand back further plan tasks
PlanResult FetchScanTasks(Context &context, const PlanTarget &target, const std::string &plan_task) {
	UCLog(context, LogLevel::LOG_DEBUG, "api-irc.FetchScanTasks " + target.Name() + " token=" + plan_task);
	auto response = api::Send(context, HttpMethod::HTTP_POST, target.TableUrl() + "/tasks", target.token,
	                          "{\"plan-task\":" + JsonQuote(plan_task) + "}");
	Json doc(response.body);
	auto root = doc.Root();
	if (!root || !yyjson_is_obj(root)) {
		throw IOException("Failed to parse fetchScanTasks response from '" + target.TableUrl() + "/tasks'");
	}
	PlanResult result;
	result.status = PlanStatus::COMPLETED;
	ParseScanTasks(root, result);
	return result;
}

//===--------------------------------------------------------------------===//
// The pushed-down filter as an Iceberg REST expression
//===--------------------------------------------------------------------===//
//! A constant as an expression literal, or empty when it has no exact one
std::string LiteralJson(Factory &factory, const Value &value) {
	if (value.IsNull()) {
		return std::string();
	}
	switch (value.GetLogicalType().GetTypeId()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
		return std::to_string(value.Cast(factory, factory.ParseType("BIGINT")).Get<int64_t>());
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
		return std::to_string(value.Cast(factory, factory.ParseType("UBIGINT")).Get<uint64_t>());
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE: {
		// %.17g round-trips a double, so a bound is never tightened; a non-finite one cannot prune
		auto number = value.Cast(factory, factory.ParseType("DOUBLE")).Get<double>();
		if (!std::isfinite(number)) {
			return std::string();
		}
		char text[64];
		snprintf(text, sizeof(text), "%.17g", number);
		return text;
	}
	case LogicalTypeId::BOOLEAN:
		return value.Get<bool>() ? "true" : "false";
	case LogicalTypeId::VARCHAR:
		return JsonQuote(value.ToText());
	default:
		return std::string();
	}
}

struct FilterSerializer {
	TableFunction::FilterPushdownInput &input;
	const std::vector<std::string> &column_names;
	Factory &factory;

	std::string Term(const Expression &column) const {
		auto index = input.GetColumnIndex(column.GetColumnIndex());
		if (index >= column_names.size() || column_names[index].empty()) {
			return std::string();
		}
		return JsonQuote(column_names[index]);
	}

	std::string Serialize(const Expression &expr) const {
		auto type = expr.GetType();
		switch (type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO: {
			if (expr.GetChildCount() != 2) {
				return std::string();
			}
			auto left = expr.GetChild(0);
			auto right = expr.GetChild(1);
			bool flipped = false;
			if (left.GetType() == ExpressionType::VALUE_CONSTANT &&
			    right.GetType() == ExpressionType::BOUND_COLUMN_REF) {
				std::swap(left, right);
				flipped = true;
			}
			if (left.GetType() != ExpressionType::BOUND_COLUMN_REF ||
			    right.GetType() != ExpressionType::VALUE_CONSTANT) {
				return std::string();
			}
			const char *op = nullptr;
			switch (type) {
			case ExpressionType::COMPARE_EQUAL:
				op = "eq";
				break;
			case ExpressionType::COMPARE_NOTEQUAL:
				op = "not-eq";
				break;
			case ExpressionType::COMPARE_LESSTHAN:
				op = flipped ? "gt" : "lt";
				break;
			case ExpressionType::COMPARE_GREATERTHAN:
				op = flipped ? "lt" : "gt";
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				op = flipped ? "gt-eq" : "lt-eq";
				break;
			default:
				op = flipped ? "lt-eq" : "gt-eq";
				break;
			}
			auto term = Term(left);
			auto literal = LiteralJson(factory, right.GetConstantValue());
			if (term.empty() || literal.empty()) {
				return std::string();
			}
			return std::string("{\"type\":\"") + op + "\",\"term\":" + term + ",\"value\":" + literal + "}";
		}
		case ExpressionType::CONJUNCTION_AND:
		case ExpressionType::CONJUNCTION_OR: {
			bool is_and = type == ExpressionType::CONJUNCTION_AND;
			std::vector<std::string> parts;
			for (idx_t i = 0; i < expr.GetChildCount(); i++) {
				auto part = Serialize(expr.GetChild(i));
				if (part.empty()) {
					// An OR with a child that cannot be said prunes nothing; an AND still prunes by the others
					if (!is_and) {
						return std::string();
					}
					continue;
				}
				parts.push_back(std::move(part));
			}
			return Combine(parts, is_and ? "and" : "or");
		}
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL: {
			if (expr.GetChildCount() != 1 || expr.GetChild(0).GetType() != ExpressionType::BOUND_COLUMN_REF) {
				return std::string();
			}
			auto term = Term(expr.GetChild(0));
			if (term.empty()) {
				return std::string();
			}
			return std::string("{\"type\":\"") + (type == ExpressionType::OPERATOR_IS_NULL ? "is-null" : "not-null") +
			       "\",\"term\":" + term + "}";
		}
		default:
			return std::string();
		}
	}

	static std::string Combine(const std::vector<std::string> &parts, const char *op) {
		if (parts.empty()) {
			return std::string();
		}
		auto result = parts[0];
		for (idx_t i = 1; i < parts.size(); i++) {
			result = std::string("{\"type\":\"") + op + "\",\"left\":" + result + ",\"right\":" + parts[i] + "}";
		}
		return result;
	}
};

void PlannedScanFilterPushdown(TableFunction::FilterPushdownInput &input) {
	auto &data = input.GetBindData<PlannedScanData>();
	if (input.GetFilterCount() == 0) {
		// A later call with nothing left says nothing; it must not drop what an earlier one captured
		return;
	}
	auto &context = input.GetContext();
	try {
		FilterSerializer serializer {input, data.column_names, context.GetFactory()};
		std::vector<std::string> parts;
		for (idx_t i = 0; i < input.GetFilterCount(); i++) {
			auto part = serializer.Serialize(input.GetFilter(i));
			if (!part.empty()) {
				parts.push_back(std::move(part));
			}
		}
		data.filter_json = FilterSerializer::Combine(parts, "and");
	} catch (std::exception &ex) {
		// The filter only prunes on the server, and DuckDB applies it again: losing it costs speed, not rows
		data.filter_json.clear();
		UCLog(context, LogLevel::LOG_WARNING,
		      "api-irc.PlanTableScan " + data.catalog_name + "." + data.schema_name + "." + data.table_name +
		          " filter serialization failed, planning unfiltered: " + ex.what());
	}
	// Nothing is accepted: DuckDB applies every filter to the rows itself
}

//===--------------------------------------------------------------------===// The planned scan
//===--------------------------------------------------------------------===//
constexpr const char *SCAN_FILE_TYPE = "STRUCT(filename VARCHAR, filter_query VARCHAR, field_ids MAP(VARCHAR, "
                                       "INTEGER), replace_field_ids BOOLEAN)";
constexpr const char *SCAN_PLAN_SECRET_PREFIX = "__internal_uc_scanplan__";

//! The scope of a credential a plan vends for `prefix`: a lone "/" stands for the table's location, a bare scheme for
//! all of it
std::string PlanCredentialScope(const std::string &prefix, const std::string &table_location) {
	if (prefix == "/" && !table_location.empty()) {
		return table_location;
	}
	bool is_scheme = !prefix.empty() && isalpha(static_cast<unsigned char>(prefix[0]));
	for (auto c : prefix) {
		if (!isalnum(static_cast<unsigned char>(c)) && c != '+' && c != '-' && c != '.') {
			is_scheme = false;
		}
	}
	return is_scheme ? prefix + "://" : prefix;
}

std::vector<std::vector<Value>> QueryRows(Connection &connection, const std::string &sql) {
	std::vector<std::vector<Value>> rows;
	auto result = connection.Execute(sql);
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

struct PlannedScanState {
	PlanTarget target;
	std::vector<PlanFile> files;
	idx_t next = 0;
	std::vector<std::string> plan_tasks;
	//! The field ids that map the columns of a file onto the reported ones, by position; set from the first file
	std::optional<std::vector<std::string>> field_ids;
};

//! Turns each storage credential of the plan into a secret of the transaction, scoped to its prefix, and drops the ones
//! an earlier plan of the transaction left beyond them
void ApplyPlanCredentials(Context &context, const PlannedScanData &data, const PlanResult &plan) {
	// The attachment is in the name: two can expose the same table, and must not drop each other's secrets
	auto prefix = std::string(SCAN_PLAN_SECRET_PREFIX) + data.attach_name + "__" + data.catalog_name + "__" +
	              data.schema_name + "__" + data.table_name + "__";
	for (idx_t i = 0; i < plan.credentials.size(); i++) {
		auto scope = PlanCredentialScope(plan.credentials[i].first, data.storage_location);
		auto credentials = api::CredentialsFromConfig(plan.credentials[i].second, scope);
		ApplyVendedCredentials(context, prefix + std::to_string(i), scope, credentials, std::string(), "transaction");
	}
	std::vector<std::string> stale;
	for (auto &secret : context.ListSecrets()) {
		auto name = secret.GetName();
		if (Lower(secret.GetStorage()) != "transaction" || !StartsWith(name, prefix)) {
			continue;
		}
		// Another table's name can extend this one's, but then the rest is not a bare index
		auto index = name.substr(prefix.size());
		if (!index.empty() && index.size() <= 19 && index.find_first_not_of("0123456789") == std::string::npos &&
		    std::stoull(index) >= plan.credentials.size()) {
			stale.push_back(name);
		}
	}
	if (stale.empty()) {
		return;
	}
	auto connection = context.ConnectInTransaction();
	for (auto &name : stale) {
		QueryRows(connection, "DROP SECRET IF EXISTS " + SqlIdentifier(name));
	}
}

void PlannedScanInitGlobal(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<PlannedScanData>();
	auto &context = input.GetContext();
	PlanTarget target {data.endpoint, data.token, data.catalog_name, data.schema_name, data.table_name};
	PlanResult plan;
	// Only the /plan call marks the endpoint: one table's unreadable file must not take the catalog off it
	try {
		plan = PlanTableScan(context, target, data.filter_json);
		if (plan.status != PlanStatus::COMPLETED) {
			// A terminal status other than completed arrives as a 200
			throw IOException("scan-plan: planning for '" + target.Name() + "' returned status '" +
			                  PlanStatusText(plan.status) + "'" +
			                  (plan.error_type.empty() ? std::string() : " type=" + plan.error_type) +
			                  (plan.error_message.empty() ? std::string() : ": " + plan.error_message));
		}
	} catch (InterruptException &) {
		throw;
	} catch (std::exception &ex) {
		if (data.gate) {
			data.gate->MarkUnavailable();
		}
		UCLog(context, LogLevel::LOG_WARNING,
		      "api-irc.PlanTableScan " + target.Name() +
		          " failed; scans of this catalog read through the Delta log for a while: " + ex.what());
		throw;
	}
	if (data.gate) {
		data.gate->MarkAvailable();
	}
	ApplyPlanCredentials(context, data, plan);
	PlannedScanState state;
	state.target = std::move(target);
	state.files = std::move(plan.files);
	state.plan_tasks = std::move(plan.plan_tasks);
	input.SetGlobalState<PlannedScanState>(std::move(state));
}

//! The rows of a data file its deletes leave, as row ranges for filter_query, or empty when it has none
std::string DeletesFilterQuery(const PlanFile &file) {
	std::string positions;
	for (auto &deletes : file.deletes) {
		if (deletes.equality) {
			throw NotImplementedException("scan-plan: table has an equality-delete file ('" + deletes.path +
			                              "') referencing data file '" + file.path +
			                              "'. Applying equality deletes requires mapping its equality-ids "
			                              "(Iceberg field ids) to this table's "
			                              "columns, which this extension does not resolve; refusing rather "
			                              "than matching columns by name");
		}
		std::string source;
		if (deletes.content_offset) {
			// A deletion vector: a deletion-vector-v1 blob at a byte range of a puffin file
			if (!deletes.content_size || *deletes.content_size < 0) {
				throw IOException("scan-plan: deletion-vector delete file '" + deletes.path + "' has content-offset " +
				                  std::to_string(*deletes.content_offset) +
				                  " but no content-size-in-bytes; the server response is malformed");
			}
			source = "SELECT pos FROM uc_read_deletion_vector(" + SqlString(deletes.path) + ", content_offset => " +
			         std::to_string(*deletes.content_offset) + ", content_size => " +
			         std::to_string(*deletes.content_size) + ")";
		} else {
			if (!deletes.format.empty() && deletes.format != "parquet") {
				throw NotImplementedException("scan-plan: positional delete file '" + deletes.path +
				                              "' has file-format '" + deletes.format +
				                              "'; only parquet position-delete files are supported");
			}
			source = "SELECT pos FROM read_parquet(" + SqlString(deletes.path) +
			         ") WHERE file_path = " + SqlString(file.path);
		}
		positions += (positions.empty() ? "" : " UNION ") + source;
	}
	if (positions.empty()) {
		return positions;
	}
	// The ranges between the deleted rows
	return "SELECT pos + 1 AS row_start, lead(pos) OVER (ORDER BY pos ASC) AS row_end, NULL::BIT AS bits FROM "
	       "(SELECT -1::BIGINT AS pos UNION " +
	       positions + ")";
}

//! Field ids that number the top-level columns of `path` by position, so that they map onto the reported ones as the
//! planned files lay them out
std::vector<std::string> PositionalFieldIds(Context &context, const std::string &path, idx_t column_count) {
	auto probe = context.ConnectInTransaction();
	auto rows =
	    QueryRows(probe, "SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet(" + SqlString(path) + "))");
	std::vector<std::string> names;
	for (idx_t i = 0; i < rows.size() && i < column_count; i++) {
		names.push_back(SqlIdentifier(rows[i][0].ToText()));
	}
	return names;
}

//! The field ids as the reader takes them: the quoted name of the i-th column maps to i + 1
Value FieldIdsValue(Factory &factory, const std::vector<std::string> &names) {
	if (names.empty()) {
		return Value::CreateNull(factory, factory.ParseType("MAP(VARCHAR, INTEGER)"));
	}
	std::vector<std::pair<Value, Value>> ids;
	for (idx_t i = 0; i < names.size(); i++) {
		ids.emplace_back(Value::Create(factory, varchar_t(names[i])),
		                 Value::Create(factory, static_cast<int32_t>(i + 1)));
	}
	return Value::CreateMap(factory, ids);
}

void PlannedScanExec(TableFunction::ExecInput &input) {
	auto &data = input.GetBindData<PlannedScanData>();
	auto &state = input.GetGlobalState<PlannedScanState>();
	auto &context = input.GetContext();
	auto &factory = context.GetFactory();
	// Lazily: a plan task is fetched only once the files before it are listed, and one may hand back none
	while (state.next >= state.files.size() && !state.plan_tasks.empty()) {
		auto token = std::move(state.plan_tasks.front());
		state.plan_tasks.erase(state.plan_tasks.begin());
		auto tasks = FetchScanTasks(context, state.target, token);
		for (auto &file : tasks.files) {
			state.files.push_back(std::move(file));
		}
		for (auto &more : tasks.plan_tasks) {
			state.plan_tasks.push_back(std::move(more));
		}
	}
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	auto count = std::min<idx_t>(state.files.size() - state.next, chunk.GetCapacity());
	vector.SetSize(count);
	auto varchar = factory.ParseType("VARCHAR");
	for (idx_t row = 0; row < count; row++) {
		auto &file = state.files[state.next++];
		if (!file.format.empty() && file.format != "parquet") {
			throw NotImplementedException("scan-plan: data file '" + file.path + "' has file-format '" + file.format +
			                              "'; only parquet data files are supported");
		}
		if (!state.field_ids) {
			state.field_ids = PositionalFieldIds(context, file.path, data.column_names.size());
		}
		auto filter_query = DeletesFilterQuery(file);
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("filename", Value::Create(factory, varchar_t(file.path)));
		fields.emplace_back("filter_query", filter_query.empty() ? Value::CreateNull(factory, varchar)
		                                                         : Value::Create(factory, varchar_t(filter_query)));
		fields.emplace_back("field_ids", FieldIdsValue(factory, *state.field_ids));
		fields.emplace_back("replace_field_ids", Value::Create(factory, true));
		vector.SetValue(row, Value::CreateStruct(factory, fields));
	}
}

//===--------------------------------------------------------------------===//
// __internal_uc_plan_table_scan: the /plan call alone, for tests
//===--------------------------------------------------------------------===//
struct PlanFunctionData {
	PlanTarget target;
	std::string filter;
};

struct PlanFunctionState {
	PlanResult result;
	bool emitted = false;
};

std::string ArgumentText(TableFunction::BindInput &input, idx_t index) {
	auto value = input.GetConstantArgument(index);
	return value.IsNull() ? std::string() : value.ToText();
}

void PlanFunctionBind(TableFunction::BindInput &input) {
	PlanFunctionData data;
	data.target.endpoint = ArgumentText(input, 0);
	while (!data.target.endpoint.empty() && data.target.endpoint.back() == '/') {
		data.target.endpoint.pop_back();
	}
	data.target.catalog = ArgumentText(input, 1);
	data.target.schema = ArgumentText(input, 2);
	data.target.table = ArgumentText(input, 3);
	data.target.token = ArgumentText(input, 4);
	if (auto index = input.FindArg("filter")) {
		data.filter = ArgumentText(input, *index);
	}
	auto &factory = input.GetContext().GetFactory();
	input.AddResultColumn("status", factory.ParseType("VARCHAR"));
	input.AddResultColumn("plan_id", factory.ParseType("VARCHAR"));
	input.AddResultColumn("n_files", factory.ParseType("BIGINT"));
	input.AddResultColumn("n_delete_files", factory.ParseType("BIGINT"));
	input.AddResultColumn("n_plan_tasks", factory.ParseType("BIGINT"));
	input.SetBindData<PlanFunctionData>(std::move(data));
}

void PlanFunctionInit(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<PlanFunctionData>();
	auto result = PlanTableScan(input.GetContext(), data.target, data.filter);
	PlanFunctionState state;
	state.result = std::move(result);
	input.SetGlobalState<PlanFunctionState>(std::move(state));
}

void PlanFunctionExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<PlanFunctionState>();
	auto chunk = input.GetOutputChunk();
	if (state.emitted) {
		for (idx_t c = 0; c < chunk.GetVectorCount(); c++) {
			chunk.GetVector(c).SetSize(0);
		}
		return;
	}
	state.emitted = true;
	auto &factory = input.GetContext().GetFactory();
	auto &result = state.result;
	std::vector<Value> values;
	values.push_back(Value::Create(factory, varchar_t(std::string(PlanStatusText(result.status)))));
	values.push_back(result.plan_id.empty() ? Value::CreateNull(factory, factory.ParseType("VARCHAR"))
	                                        : Value::Create(factory, varchar_t(result.plan_id)));
	values.push_back(Value::Create(factory, static_cast<int64_t>(result.files.size())));
	values.push_back(Value::Create(factory, static_cast<int64_t>(result.delete_file_count)));
	values.push_back(Value::Create(factory, static_cast<int64_t>(result.plan_tasks.size())));
	for (idx_t c = 0; c < chunk.GetVectorCount() && c < values.size(); c++) {
		auto vector = chunk.GetVector(c);
		vector.SetSize(1);
		vector.SetValue(0, values[c]);
	}
}

//===--------------------------------------------------------------------===//
// uc_read_deletion_vector: the positions a deletion-vector-v1 blob deletes
//===--------------------------------------------------------------------===//
constexpr uint8_t DELETION_VECTOR_MAGIC[] = {0xD1, 0xD3, 0x39, 0x64};
constexpr uint8_t PUFFIN_MAGIC[] = {'P', 'F', 'A', '1'};

uint32_t LoadBigEndian32(const uint8_t *data) {
	return (uint32_t(data[0]) << 24) | (uint32_t(data[1]) << 16) | (uint32_t(data[2]) << 8) | uint32_t(data[3]);
}

uint32_t LoadLittleEndian32(const uint8_t *data) {
	return uint32_t(data[0]) | (uint32_t(data[1]) << 8) | (uint32_t(data[2]) << 16) | (uint32_t(data[3]) << 24);
}

uint32_t Crc32(const uint8_t *data, size_t length) {
	uint32_t crc = 0xFFFFFFFF;
	for (size_t i = 0; i < length; i++) {
		crc ^= data[i];
		for (int bit = 0; bit < 8; bit++) {
			crc = (crc & 1) ? (0xEDB88320 ^ (crc >> 1)) : (crc >> 1);
		}
	}
	return crc ^ 0xFFFFFFFF;
}

//! Decodes a blob: vector_size (4, BE) | magic (4) | n_bitmaps (8, LE) | {key (4, LE) | portable roaring}* | CRC32 (4,
//! BE) over magic..last bitmap
void DecodeDeletionVector(const uint8_t *blob, size_t length, const std::string &path, std::set<int64_t> &out) {
	auto corrupt = [&](const std::string &why) {
		return InvalidInputException("Deletion vector blob in \"" + path + "\" is corrupt (" + why + ")");
	};
	// The smallest one holds no bitmap: size, magic, count and checksum
	if (length < 20) {
		throw InvalidInputException("Deletion vector blob in \"" + path + "\" is too small (" + std::to_string(length) +
		                            " bytes)");
	}
	auto end = blob + length;
	auto pos = blob + 4;
	auto checksummed = pos;
	if (memcmp(pos, DELETION_VECTOR_MAGIC, 4) != 0) {
		throw InvalidInputException("Deletion vector blob in \"" + path + "\" has a magic mismatch");
	}
	pos += 4;
	int64_t bitmap_count;
	memcpy(&bitmap_count, pos, sizeof(bitmap_count));
	pos += sizeof(bitmap_count);
	if (bitmap_count < 0) {
		throw corrupt("bad bitmap count");
	}
	for (int64_t i = 0; i < bitmap_count; i++) {
		if (end - pos < 4) {
			throw corrupt("truncated bitmap key");
		}
		auto key = LoadLittleEndian32(pos);
		pos += 4;
		auto available = static_cast<size_t>(end - pos);
		auto size =
		    roaring::api::roaring_bitmap_portable_deserialize_size(reinterpret_cast<const char *>(pos), available);
		if (size == 0 || size > available) {
			throw corrupt("bad bitmap payload");
		}
		auto bitmap = roaring::Roaring::readSafe(reinterpret_cast<const char *>(pos), size);
		pos += size;
		auto high = static_cast<int64_t>(key) << 32;
		for (auto low : bitmap) {
			out.insert(high | static_cast<int64_t>(low));
		}
	}
	if (end - pos != 4) {
		throw corrupt("trailing bytes after checksum");
	}
	if (Crc32(checksummed, static_cast<size_t>(pos - checksummed)) != LoadBigEndian32(pos)) {
		throw InvalidInputException("Deletion vector blob in \"" + path +
		                            "\" failed its checksum (corrupt or truncated)");
	}
}

//! The deletion vector blobs of a whole file: those its puffin footer lists, or the file itself when it is a bare blob
std::vector<std::pair<size_t, size_t>> PuffinBlobs(const std::string &data, const std::string &path) {
	auto bytes = reinterpret_cast<const uint8_t *>(data.data());
	auto size = data.size();
	constexpr size_t TAIL = 12;
	if (size >= 4 + 4 + TAIL && memcmp(bytes, PUFFIN_MAGIC, 4) == 0) {
		auto corrupt = [&](const std::string &why) {
			return InvalidInputException("Puffin file \"" + path + "\" is corrupt - " + why);
		};
		if (memcmp(bytes + size - 4, PUFFIN_MAGIC, 4) != 0) {
			throw corrupt("trailing magic mismatch");
		}
		auto flags = LoadLittleEndian32(bytes + size - 8);
		if (flags & 1) {
			throw InvalidInputException("Puffin file \"" + path + "\" has a compressed footer, which is not supported");
		}
		if (flags != 0) {
			throw InvalidInputException("Puffin file \"" + path + "\" has unsupported footer flags");
		}
		size_t payload_size = LoadLittleEndian32(bytes + size - TAIL);
		if (payload_size > size - (4 + 4 + TAIL)) {
			throw corrupt("footer payload size out of range");
		}
		auto payload_start = size - TAIL - payload_size;
		if (memcmp(bytes + payload_start - 4, PUFFIN_MAGIC, 4) != 0) {
			throw corrupt("footer magic mismatch");
		}
		auto blob_section_end = payload_start - 4;
		Json doc(data.substr(payload_start, payload_size));
		auto blobs = yyjson_obj_get(doc.Root(), "blobs");
		if (!blobs || !yyjson_is_arr(blobs)) {
			throw corrupt("footer has no \"blobs\" list");
		}
		std::vector<std::pair<size_t, size_t>> result;
		size_t idx, max;
		yyjson_val *blob;
		yyjson_arr_foreach(blobs, idx, max, blob) {
			if (JsonText(blob, "type") != "deletion-vector-v1") {
				continue;
			}
			auto offset = JsonInt(blob, "offset");
			auto length = JsonInt(blob, "length");
			if (!offset || !length || *offset < 4 || *length < 0 || static_cast<size_t>(*length) > blob_section_end ||
			    static_cast<size_t>(*offset) > blob_section_end - static_cast<size_t>(*length)) {
				throw corrupt("blob offset/length out of range");
			}
			result.emplace_back(static_cast<size_t>(*offset), static_cast<size_t>(*length));
		}
		return result;
	}
	if (size >= 8 && memcmp(bytes + 4, DELETION_VECTOR_MAGIC, 4) == 0) {
		return {{0, size}};
	}
	throw InvalidInputException("File \"" + path + "\" is not a valid deletion vector - magic mismatch");
}

std::string ReadRange(Context &context, const std::string &path, std::optional<std::pair<int64_t, int64_t>> range) {
	auto fs = context.GetFileSystem();
	auto handle = fs.OpenFile(path, {FileFlags::READ});
	int64_t offset = range ? range->first : 0;
	int64_t length = range ? range->second : static_cast<int64_t>(handle.Size());
	std::string buffer(static_cast<size_t>(length), '\0');
	idx_t read = 0;
	while (read < static_cast<idx_t>(length)) {
		auto bytes = handle.ReadAt(&buffer[read], static_cast<idx_t>(length) - read, static_cast<idx_t>(offset) + read);
		if (bytes == 0) {
			throw IOException("Could not read the deletion vector of " + path);
		}
		read += bytes;
	}
	return buffer;
}

struct DeletionVectorData {
	std::string path;
	std::optional<std::pair<int64_t, int64_t>> range;
};

struct DeletionVectorState {
	std::vector<int64_t> positions;
	idx_t next = 0;
};

void DeletionVectorBind(TableFunction::BindInput &input) {
	DeletionVectorData data;
	data.path = ArgumentText(input, 0);
	std::optional<Value> offset, size;
	if (auto index = input.FindArg("content_offset")) {
		auto value = input.GetConstantArgument(*index);
		if (!value.IsNull()) {
			offset = std::move(value);
		}
	}
	if (auto index = input.FindArg("content_size")) {
		auto value = input.GetConstantArgument(*index);
		if (!value.IsNull()) {
			size = std::move(value);
		}
	}
	if (offset.has_value() != size.has_value()) {
		throw InvalidInputException("uc_read_deletion_vector: 'content_offset' and 'content_size' must be given "
		                            "together (or neither, to read the whole file)");
	}
	if (offset) {
		auto first = offset->Get<int64_t>();
		auto second = size->Get<int64_t>();
		if (first < 0 || second < 0) {
			throw InvalidInputException("uc_read_deletion_vector: 'content_offset' "
			                            "and 'content_size' must be non-negative");
		}
		data.range = std::make_pair(first, second);
	}
	input.AddResultColumn("pos", input.GetContext().GetFactory().ParseType("BIGINT"));
	input.SetBindData<DeletionVectorData>(std::move(data));
}

void DeletionVectorInit(TableFunction::InitGlobalInput &input) {
	auto &data = input.GetBindData<DeletionVectorData>();
	auto &context = input.GetContext();
	auto contents = ReadRange(context, data.path, data.range);
	std::set<int64_t> positions;
	auto bytes = reinterpret_cast<const uint8_t *>(contents.data());
	if (data.range) {
		DecodeDeletionVector(bytes, contents.size(), data.path, positions);
	} else {
		for (auto &blob : PuffinBlobs(contents, data.path)) {
			DecodeDeletionVector(bytes + blob.first, blob.second, data.path, positions);
		}
	}
	DeletionVectorState state;
	state.positions.assign(positions.begin(), positions.end());
	input.SetGlobalState<DeletionVectorState>(std::move(state));
}

void DeletionVectorExec(TableFunction::ExecInput &input) {
	auto &state = input.GetGlobalState<DeletionVectorState>();
	auto chunk = input.GetOutputChunk();
	auto vector = chunk.GetVector(0);
	auto count = std::min<idx_t>(state.positions.size() - state.next, chunk.GetCapacity());
	auto out = vector.GetDataMutable<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		out[i] = state.positions[state.next++];
	}
	vector.SetSize(count);
}

} // namespace

TableFunction MakePlannedScanFunction(Factory &factory) {
	auto function = TableFunction::Create(factory);
	function.SetName("uc_scan_plan");
	function.SetFileReader("read_parquet", factory.ParseType(SCAN_FILE_TYPE));
	function.SetInitGlobalCallback(PlannedScanInitGlobal);
	function.SetExecCallback(PlannedScanExec);
	function.SetFilterPushdownCallback(PlannedScanFilterPushdown);
	return function;
}

void BindPlannedScan(VirtualTableEntry::ScanBindInput &input, PlannedScanData data) {
	auto &factory = input.GetContext().GetFactory();
	// The files are mapped by position onto the columns UC reports (see PositionalFieldIds)
	std::vector<std::pair<Value, Value>> schema;
	auto varchar = factory.ParseType("VARCHAR");
	for (idx_t i = 0; i < data.column_names.size(); i++) {
		std::vector<std::pair<std::string, Value>> fields;
		fields.emplace_back("name", Value::Create(factory, varchar_t(data.column_names[i])));
		fields.emplace_back("type", Value::Create(factory, varchar_t(data.column_types[i])));
		fields.emplace_back("default_value", Value::CreateNull(factory, varchar));
		schema.emplace_back(Value::Create(factory, static_cast<int32_t>(i + 1)), Value::CreateStruct(factory, fields));
	}
	input.SetReaderOption("schema", Value::CreateMap(factory, schema));
	// The scan is planned once its filters are known: allow_empty and hive detection would each ask for the first file
	// at bind, which plans it without them
	input.SetReaderOption("hive_partitioning", Value::Create(factory, false));
	input.SetBindData<PlannedScanData>(std::move(data));
}

void RegisterScanFunctions(Extension &extension, Factory &factory) {
	auto varchar = factory.ParseType("VARCHAR");
	auto bigint = factory.ParseType("BIGINT");

	auto plan = TableFunction::Create(factory);
	plan.SetName("__internal_uc_plan_table_scan");
	plan.WithSignature([&](FunctionSignature &signature) {
		for (auto name : {"endpoint", "catalog", "schema", "table", "token"}) {
			signature.AddParameter(name, varchar, FunctionParameterKind::POSITIONAL_ONLY);
		}
		signature.AddParameter("filter", varchar, Value::CreateNull(factory, varchar),
		                       FunctionParameterKind::NAMED_ONLY);
	});
	plan.SetBindCallback(PlanFunctionBind);
	plan.SetInitGlobalCallback(PlanFunctionInit);
	plan.SetExecCallback(PlanFunctionExec);
	extension.Register(plan);

	auto deletion_vector = TableFunction::Create(factory);
	deletion_vector.SetName("uc_read_deletion_vector");
	deletion_vector.WithSignature([&](FunctionSignature &signature) {
		signature.AddParameter("path", varchar, FunctionParameterKind::POSITIONAL_ONLY);
		signature.AddParameter("content_offset", bigint, Value::CreateNull(factory, bigint),
		                       FunctionParameterKind::NAMED_ONLY);
		signature.AddParameter("content_size", bigint, Value::CreateNull(factory, bigint),
		                       FunctionParameterKind::NAMED_ONLY);
	});
	deletion_vector.SetBindCallback(DeletionVectorBind);
	deletion_vector.SetInitGlobalCallback(DeletionVectorInit);
	deletion_vector.SetExecCallback(DeletionVectorExec);
	extension.Register(deletion_vector);
}

} // namespace uc_v2
