// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#include <future>
#include <chrono>
#include <mutex>

#include "polaris_rpc/proxy.h"

#include "ChannelListener.h"
#include "types.h"

#include "log.h"
#include "polaris_rpc_info.pb.h"
#include "CallbackManager.h"

// extern "C" {
//     void communication_debug(uint32_t prop, uint8_t* value, uint32_t size);
// }

namespace polaris {
namespace rpc {

class ProxyImpl : public Proxy {
public:

    ProxyImpl() {
        CallbackManager::create();
        mListener = std::make_shared<ChannelListener>();
        mListener->Init(std::bind(&ProxyImpl::onRequest, this, std::placeholders::_1
            , std::placeholders::_2, std::placeholders::_3));
        mListener->connect("polaris_fdbus_platform");
    }

    virtual ~ProxyImpl() = default;

    void onRequest(const std::string& from
        , const polaris::rpc::info& info, polaris::rpc::info& rep_info) {
            Log("Rx from %s msg_group:%s, topic:%s\n",
                from.c_str(), info.msg_group().c_str(), info.topic().c_str());

            switch(info.msg_cmd()) {
            case COMMUNICATION_CMD_UNICAST: {
                std::lock_guard<std::mutex> _l(mCallbackMapMutex);
                CallbackManagerInst.run(info.msg_group(), info.topic(), [&](std::string& buffer){
                    buffer = info.payload();
                });
                break;
            }
            case COMMUNICATION_CMD_TERMINATE:
                Log("disconnect Rx from:%s\n", from.c_str());
                handleReconnection();
                break;
            case COMMUNICATION_CMD_CONNECTED:
                Log("connected Rx from:%s\n", from.c_str());
                break;
            default:
                break;
            }
        }

    void handleReconnection() {
        std::thread([this]{
            while(!mListener->reconnect("polaris_fdbus_platform")) {
                usleep(100000);
            }
            resubscribeAll();
        }).detach();
    }

    void resubscribeAll() {
        CallbackManagerInst.resubscribe([this](const std::string& msg_group, const std::string& topic){
            polaris::rpc::info info;
            info.set_msg_group(msg_group);
            info.set_msg_cmd(COMMUNICATION_CMD_SUBSCRIBE);
            info.set_payload("");
            info.set_topic(topic);
            mListener->send(info, null_callback);
        });
    }

    Error request(const std::string& msg_group, const std::string& topic, const uint8_t* payload, size_t size) {
        polaris::rpc::info info;
        info.set_msg_cmd(COMMUNICATION_CMD_SET);
        info.set_msg_group(msg_group);
        info.set_topic(topic);
        info.set_payload(std::move(std::string((char*)payload, size)));
        return -1 != mListener->send(info, null_callback) ? NO_ERROR : UNEXPECTED_ERROR;
    }

    Error subscribe(const std::string& msg_group, const std::vector<std::string>& props
        , const Callback& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        
        polaris::rpc::info info;
        info.set_msg_group(msg_group);
        info.set_msg_cmd(COMMUNICATION_CMD_SUBSCRIBE);
        info.set_payload("");
        
        // Special handling for file_download
        if(msg_group == "file_download") {
            char _topic[128] = {'\0'};
            snprintf(_topic, 127, "pid_%u", getpid());
            std::string topic = std::string(_topic, strlen(_topic));
            info.set_topic(topic);
            
            if(mListener->send(info, null_callback) == -1) {
                return UNEXPECTED_ERROR;
            }
            CallbackManagerInst.subscribe(msg_group, topic, std::move(callback));
            return NO_ERROR;
        }
        
        // Handle empty or multiple props
        auto topics = props.empty() ? std::vector<std::string>{""} : props;
        int32_t result = 0;
        
        for (const auto& topic : topics) {
            info.set_topic(topic);
            result |= mListener->send(info, null_callback);
            CallbackManagerInst.subscribe(msg_group, topic, std::move(callback));
        }
        
        return result == -1 ? UNEXPECTED_ERROR : NO_ERROR;
    }

    Error download(const Property& source, const Property& target) {
        char _topic[128] = {'\0'};
        snprintf(_topic, 127, "pid_%u", getpid());

        std::string topic = std::string(_topic, strlen(_topic));
        polaris::rpc::info info;
        info.set_msg_cmd(COMMUNICATION_CMD_DOWNLOAD);
        info.set_msg_group(source);
        info.set_topic(target);
        info.set_payload(topic);
        return -1 != mListener->send(info, null_callback) ? NO_ERROR : UNEXPECTED_ERROR;
    }

    Error unSubscribe(const std::string& msg_group, const std::vector<std::string>& props) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);

        polaris::rpc::info info;
        info.set_msg_group(msg_group);
        info.set_msg_cmd(COMMUNICATION_CMD_UNSUBSCRIBE);
        info.set_payload("");
        
        auto topics = props.empty() ? std::vector<std::string>{""} : props;
        int32_t result = 0;
        
        for (const auto& topic : topics) {
            info.set_topic(topic);
            CallbackManagerInst.unsubscribe(msg_group, topic);
            result |= mListener->send(info, null_callback);
        }
        
        return result == -1 ? UNEXPECTED_ERROR : NO_ERROR;
    }

private:

    //friend void ::communication_debug(uint32_t prop, uint8_t* byte, uint32_t size);

    std::shared_ptr<ChannelListener> mListener = nullptr;
    std::mutex mCallbackMapMutex;
};

std::shared_ptr<Proxy> communicationIF() {
    static auto instance = std::make_shared<ProxyImpl>();
    return instance;
}
} // namespace rpc
} // namespace polaris