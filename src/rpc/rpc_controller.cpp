#include "nanorpc/rpc/rpc_controller.hpp"

#include <utility>

namespace nanorpc::rpc {

void NanoRpcController::Reset() {
    failed_ = false;
    canceled_ = false;
    error_code_ = ERR_OK;
    error_text_.clear();
    request_id_ = 0;
    attempts_used_ = 0;
    latency_us_ = 0;
}

void NanoRpcController::SetFailed(const std::string& reason) {
    failed_ = true;
    if (error_code_ == ERR_OK) {
        error_code_ = ERR_INTERNAL;
    }
    error_text_ = reason;
}

void NanoRpcController::set_error(ErrorCode code, std::string reason) {
    error_code_ = code;
    failed_ = (code != ERR_OK);
    error_text_ = std::move(reason);
}

}  // namespace nanorpc::rpc
