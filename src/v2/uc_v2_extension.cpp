#include "uc_v2.hpp"

using namespace duckdb::cxx;

DUCKDB_CPP_EXTENSION_ENTRYPOINT(Extension &extension, Context &context) {
	auto &factory = context.GetFactory();
	auto log_type = LogType::Create(factory);
	log_type.SetName("unity_catalog").SetLevel(LogLevel::LOG_DEBUG);
	extension.Register(log_type);
	uc_v2::RegisterCatalog(extension, factory);
	uc_v2::RegisterCommitFunction(extension, factory);
	uc_v2::RegisterCheckpointFunctions(extension, factory);
	uc_v2::RegisterScanFunctions(extension, factory);
}
