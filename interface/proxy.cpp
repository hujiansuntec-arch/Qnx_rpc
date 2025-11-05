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
            Log("disconnect Rx from:%s\n",
                from.c_str());
            std::thread([=]{
                while(!mListener->reconnect("polaris_fdbus_platform")) {
                    usleep(100000);
                }
                CallbackManagerInst.resubscribe([=](const std::string& msg_group, const std::string& topic){
                    polaris::rpc::info info;

                    info.set_msg_group(msg_group);
                    info.set_msg_cmd(COMMUNICATION_CMD_SUBSCRIBE);
                    info.set_payload("");
                    info.set_topic(topic);
                    mListener->send(info, null_callback);
                });

            }).detach();

            break;
            case COMMUNICATION_CMD_CONNECTED:
            Log("connected Rx from:%s\n",
                from.c_str());
            break;
            default:
                break;
            }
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
        int32_t r = 0;
        polaris::rpc::info info;

        info.set_msg_group(msg_group);
        info.set_msg_cmd(COMMUNICATION_CMD_SUBSCRIBE);
        info.set_payload("");
        if(!msg_group.compare("file_download")) {
            char _topic[128] = {'\0'};
            snprintf(_topic, 127, "pid_%u", getpid());
            std::string topic = std::string(_topic, strlen(_topic));
            info.set_topic(topic);
            r |= mListener->send(info, null_callback);

            CallbackManagerInst.subscribe(msg_group, topic, std::move(callback));
            return -1 == r ? UNEXPECTED_ERROR : NO_ERROR;
        }
        if(props.empty()) {
            info.set_topic("");
            r |= mListener->send(info, null_callback);

            CallbackManagerInst.subscribe(msg_group, "", std::move(callback));
        }
        for (auto prop : props) {
            info.set_topic(prop);
            r |= mListener->send(info, null_callback);

            CallbackManagerInst.subscribe(msg_group, prop, std::move(callback));
        }
        return -1 == r ? UNEXPECTED_ERROR : NO_ERROR;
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

        uint32_t r = 0;
        polaris::rpc::info info;

        info.set_msg_group(msg_group);
        info.set_msg_cmd(COMMUNICATION_CMD_UNSUBSCRIBE);
        info.set_payload("");
        if(props.empty()) {
            info.set_topic("");
            CallbackManagerInst.unsubscribe(msg_group, "");
            r |= mListener->send(info, null_callback);
        }
        for (auto prop : props) {
            info.set_topic(prop);
            CallbackManagerInst.unsubscribe(msg_group, prop);
            r |= mListener->send(info, null_callback);
        }
        return -1 == r ? UNEXPECTED_ERROR : NO_ERROR;
    }

private:

    //friend void ::communication_debug(uint32_t prop, uint8_t* byte, uint32_t size);

    std::shared_ptr<ChannelListener> mListener = nullptr;

    std::mutex mPromiseMutex;
    std::promise<polaris::rpc::info> mPromise;

    std::mutex mCallbackMapMutex;
    std::list<std::tuple<std::string, Callback>> mCallbackMap;
};

std::shared_ptr<Proxy> communicationIF() {
    static auto instance = std::make_shared<ProxyImpl>();
    return instance;
}
} // namespace rpc
} // namespace polaris