#pragma once

#include <stdint.h>
#include <list>
#include <tuple>
#include <algorithm>
#include <functional>
#include <mutex>
#include "Singleton.h"
#include "log.h"

namespace polaris {
namespace rpc {

class CallbackManager {
public:
    CallbackManager() = default;
    ~CallbackManager() = default;
    
    using Callback = std::function<void(const std::string& msg_group, const std::string& topic, const uint8_t* payload, size_t size)>;
    using callback_info = std::tuple<std::string, std::string, Callback>;
    
    DECLARE_SINGLETON(CallbackManager)

    void subscribe(const std::string& msg_group, const std::string& topic, const Callback&& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        Log("subscribe msg_group:%s topic:%s\n", msg_group.c_str(), topic.c_str());
        m_map.emplace_back(msg_group, topic, std::move(callback));
    }

    void unsubscribe(const std::string& msg_group, const std::string& topic) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        m_map.remove_if([&](const callback_info& property) {
            return msg_group == std::get<PROPERTY_KEY_GROUP>(property) &&
                   (topic.empty() || topic == std::get<PROPERTY_KEY_TOPIC>(property));
        });
    }

    void resubscribe(const std::function<void(const std::string& msg_group, const std::string& topic)>& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        for (const auto& property : m_map) {
            callback(std::get<PROPERTY_KEY_GROUP>(property), std::get<PROPERTY_KEY_TOPIC>(property));
        }
    }

    void run(const std::string& msg_group, const std::string& topic, const std::function<void(std::string& payload)>&& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        if(m_map.empty()) {
            return;
        }

        for (auto& property : m_map) {
            const auto& prop_group = std::get<PROPERTY_KEY_GROUP>(property);
            const auto& prop_topic = std::get<PROPERTY_KEY_TOPIC>(property);
            
            if (msg_group == prop_group && 
                (topic == prop_topic || prop_topic.empty())) {
                std::string info;
                callback(info);
                std::get<PROPERTY_KEY_CALLBACK>(property)(msg_group, topic, 
                    reinterpret_cast<const uint8_t*>(info.c_str()), info.length());
            }
        }
    }

private:
    CallbackManager(const CallbackManager&) = delete;
    CallbackManager& operator=(const CallbackManager&) = delete;

    enum property_key_t {
        PROPERTY_KEY_GROUP,
        PROPERTY_KEY_TOPIC,
        PROPERTY_KEY_CALLBACK,
    };

    std::list<callback_info> m_map;
    std::mutex mCallbackMapMutex;
};

#define CallbackManagerInst CallbackManager::instance()

} // namespace rpc
} // namespace polaris
