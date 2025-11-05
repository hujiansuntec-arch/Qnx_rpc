// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

#include "ChannelListener.h"
#include "polaris_rpc_info.pb.h"

namespace polaris {
namespace rpc {

class PolarisRpcIf {
public:

    explicit PolarisRpcIf() {
    }

    void Init(const std::function<void(const std::string&, const polaris::rpc::info&, polaris::rpc::info&)>& callback) {
        mListener = std::make_shared<ChannelListener>();
        mListener->Init(callback);
        mListener->bind("polaris_fdbus_platform");
    }

    int32_t unicast(const polaris::rpc::info& v, const std::string& to) {
        return mListener->unicast(v, to, null_callback);
    }

    bool reconnect(const std::string& to) {
        return mListener->reconnect(to);
    }

    virtual ~PolarisRpcIf() = default;

private:
    std::shared_ptr<ChannelListener> mListener = nullptr;
};

}
}
