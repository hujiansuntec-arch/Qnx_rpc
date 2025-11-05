// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

#include <stdint.h>

namespace polaris {
namespace rpc {

typedef enum {
    COMMUNICATION_CMD_SET         = 1,
    COMMUNICATION_CMD_SUBSCRIBE   = 3,
    COMMUNICATION_CMD_UNSUBSCRIBE = 4,
    COMMUNICATION_CMD_UNICAST     = 5,
    COMMUNICATION_CMD_TERMINATE   = 6,
    COMMUNICATION_CMD_CONNECTED   = 7,
    COMMUNICATION_CMD_DOWNLOAD    = 8,
} communication_cmd_t;
} // namespace rpc
} // namespace polaris