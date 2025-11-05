#pragma once
#include <fdbus/fdbus.h>
namespace polaris {
namespace rpc {

enum PolarisErrorCode
{
    POLARIS_ERR_OK = 0,
    POLARIS_ERR_BUSY,
    POLARIS_ERR_IDLE,
    POLARIS_ERR_DATA,
};

class FdbBroadCast : public ipc::fdbus::IFdbParcelable
{
public:
    std::string msg_group;
    std::string topic;
    std::string payload_buffer;

    void serialize(ipc::fdbus::CFdbSimpleSerializer &serializer) const
    {
        serializer << msg_group << topic << payload_buffer;
    }
    void deserialize(ipc::fdbus::CFdbSimpleDeserializer &deserializer)
    {
        deserializer >> msg_group >> topic >> payload_buffer;
    }
};
}
}
