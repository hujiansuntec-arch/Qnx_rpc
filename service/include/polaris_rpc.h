// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

#include "polaris_rpcIF.h"
#include "polaris_rpc_comm.h"
#include "polaris_trans.h"

#include "types.h"
#include "polaris_rpc_protocal.h"
#include <thread>

namespace polaris {
namespace rpc {
#define FILE_DOWNLOAD "file_download"
class polaris_rpc {
public:

    polaris_rpc();

    virtual ~polaris_rpc() = default;

    void onRequest(const std::string& from, const polaris::rpc::info& info, polaris::rpc::info& rep_info);
    void onCallback(const FdbBroadCast&& info);
    void parse(FdbBroadCast &req, const polaris::rpc::info& info);
    void parse(polaris::rpc::info& info, const FdbBroadCast &&rep);

    virtual bool suspend();

    virtual bool resume();

private:
    std::shared_ptr<PolarisRpcIf> mServiceIF = nullptr;
    std::shared_ptr<PolarisRpcComm> m_polaris_rpc_comm = nullptr;
    std::shared_ptr<polaris::trans::PolarisTrans> m_polaris_trans = nullptr;
    std::thread mThread;
};

} // namespace communication
}
