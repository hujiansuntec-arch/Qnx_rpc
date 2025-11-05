// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#include <unistd.h>

#include "polaris_rpc.h"

#include "LifeCycle.h"

int main(int argc, char** argv) {
    auto service = std::make_shared<polaris::rpc::polaris_rpc>();
    auto* r = polaris::thruster::Runner::setup(new polaris::rpc::LifeCycle<polaris::rpc::polaris_rpc>(service));
    return r->start();
}