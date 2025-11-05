// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

#include "thruster/thruster.h"

namespace polaris {
namespace rpc {

template<typename Reference>
class LifeCycle : public polaris::thruster::Actions {
public:

    explicit LifeCycle(std::shared_ptr<Reference> ref)
    : polaris::thruster::Actions("polaris_rpc"),
     mRef(ref) {

    }

    virtual ~LifeCycle() {
        mRef = nullptr;
    }

    virtual bool init(bool first) {
        return true;
    }

    virtual void start() {

    }

    virtual bool suspend() {
        return mRef->suspend();
    }

    virtual bool resume() {
        return mRef->resume();
    }

    virtual bool stop() {
        return true;
    }

    virtual void debug(const std::vector<std::string>& args, polaris::thruster::Dump* out) {

    }

private:
    DISALLOW_COPY_AND_ASSIGN(LifeCycle);

    std::shared_ptr<Reference> mRef;
};
} // namespace communication
}