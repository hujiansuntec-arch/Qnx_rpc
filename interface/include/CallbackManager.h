#pragma once

#include <stdint.h>

#include <list>
#include <tuple>
#include "Singleton.h"
#include "log.h"

namespace polaris {
namespace rpc {

class CallbackManager {
public:
    CallbackManager(){};
    ~CallbackManager() {};
    using Callback = std::function<void(const std::string& msg_group, const std::string& topic, const uint8_t* payload, size_t size)>;
    //using CallBack_Sp = ::android::sp<::baidu::polaris::rpc::V1_0::IPolarisRpcCallback>;
    using callback_info = std::tuple<std::string, std::string, Callback>;
    DECLARE_SINGLETON(CallbackManager)

    void subscribe(const std::string& msg_group, const std::string& topic, const Callback&& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        Log("subscribe msg_group:%s topic:%s\n", msg_group.c_str(), topic.c_str());

        m_map.push_back({msg_group, topic, callback});
    }

    void unsubscribe(std::string msg_group, std::string topic) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        while(1) {
            auto iter = std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if(msg_group == std::get<PROPERTY_KEY_GROUP>(property)
                    && (topic == std::get<PROPERTY_KEY_TOPIC>(property) || topic == "")){
                    return true;
                }
                return false;
            });
            if (iter != m_map.end())
            {
                m_map.erase(iter);
            }
            else {
                break;
            }
        }
    }

    void resubscribe(const std::function<void(const std::string& msg_group, const std::string& topic)>& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                callback(std::get<PROPERTY_KEY_GROUP>(property), std::get<PROPERTY_KEY_TOPIC>(property));
                return false;
            });
    }

    void run(const std::string& msg_group, const std::string& topic, const std::function<void(std::string& payload)>&& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        if(m_map.empty()) {
            return;
        }

        std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if (msg_group == std::get<PROPERTY_KEY_GROUP>(property)
                    && (topic == std::get<PROPERTY_KEY_TOPIC>(property) || std::get<PROPERTY_KEY_TOPIC>(property) == "")) {
                    std::string info;

                    callback(info);
                    std::get<PROPERTY_KEY_CALLBACK>(property)(msg_group, topic, (uint8_t*)info.c_str(), info.length());
                }
                return false;
            });
    }

private:
    CallbackManager(const CallbackManager&);
    CallbackManager& operator=(const CallbackManager&);

    typedef enum {
        PROPERTY_KEY_GROUP,
        PROPERTY_KEY_TOPIC,
        PROPERTY_KEY_CALLBACK,
    } property_key_t;

    std::list<callback_info> m_map;
    std::mutex mCallbackMapMutex;
};
#define CallbackManagerInst CallbackManager::instance()
}
}
