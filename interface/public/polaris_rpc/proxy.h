// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

#include <stdint.h>
#include <memory>
#include <vector>

namespace polaris {
namespace rpc {
#define FILE_DOWNLOAD "file_download"
class Proxy {
public:
    using Property = std::string;
    using Callback = std::function<void(const Property& msg_group, const Property& topic, const uint8_t* payload, size_t size)>;

    enum Error{
        NO_ERROR         = 0,
        INVALID_ARG      = 1,
        UNEXPECTED_ERROR = 2,
    };

    virtual Error request(const Property& msg_group, const Property& topic, const uint8_t* payload, size_t size) = 0;

    virtual Error subscribe(const Property& msg_group, const std::vector<Property>& props, const Callback& callback) = 0;

    virtual Error download(const Property& msg_group, const Property& props) = 0;

    virtual Error unSubscribe(const Property& msg_group, const std::vector<Property>& props) = 0;
};

std::shared_ptr<Proxy> communicationIF();

} // namespace rpc
} // namespace polaris
