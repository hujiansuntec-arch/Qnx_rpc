#pragma once

#include <stdint.h>

#include <list>
#include <tuple>
#include "Singleton.h"
#include "polaris_rpc_info.pb.h"
#include "log.h"

namespace polaris {
namespace rpc {

class CallbackManager {
public:
    CallbackManager(){};
    ~CallbackManager() {};
    using CallBack = std::function<void(const std::string& from, const polaris::rpc::info&)>;
    using callback_info = std::tuple<std::string , std::string, std::string, CallBack>;
    DECLARE_SINGLETON(CallbackManager)

    void subscribe(std::string msg_group, std::string topic, std::string from, const CallBack& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        auto iter = std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if (msg_group == std::get<PROPERTY_KEY_GROUP>(property)
                    && topic == std::get<PROPERTY_KEY_TOPIC>(property)
                    && from == std::get<PROPERTY_KEY_FROM>(property)) {
                    return true;
                }
                return false;
            });

        if (iter == m_map.end()) {
            m_map.push_back({msg_group, topic, from, std::move(callback)});
        }
    }

    void unsubscribe(const std::string& msg_group, const std::string& topic, const std::string& from) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        auto iter = std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if (msg_group == std::get<PROPERTY_KEY_GROUP>(property)
                    && from == std::get<PROPERTY_KEY_FROM>(property)
                    && (topic == std::get<PROPERTY_KEY_TOPIC>(property) || topic == "")) {
                    return true;
                }
                return false;
            });

        if (iter != m_map.end()) {
            m_map.erase(iter);
        }
    }

    void terminate(const std::string& from) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);
        while(1) {
            auto iter = std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if (from == std::get<PROPERTY_KEY_FROM>(property)) {
                    return true;
                }
                return false;
            });

            if (iter != m_map.end()) {
                m_map.erase(iter);
            }
            else {
                break;
            }
        }
    }

    void run(const std::string& msg_group, const std::string& topic, const std::function<void(polaris::rpc::info&)>&& callback) {
        std::lock_guard<std::mutex> _l(mCallbackMapMutex);

        std::find_if(m_map.begin(), m_map.end(),
            [&] (callback_info& property) {
                if (msg_group == std::get<PROPERTY_KEY_GROUP>(property)
                    && (topic == std::get<PROPERTY_KEY_TOPIC>(property) || "" == std::get<PROPERTY_KEY_TOPIC>(property))) {
                    polaris::rpc::info info;

                    callback(info);
                    Log("run from:%s msg_group:%s topic:%s\n", std::string(std::get<PROPERTY_KEY_FROM>(property)).c_str(),
                        std::get<PROPERTY_KEY_GROUP>(property), std::get<PROPERTY_KEY_TOPIC>(property));
                    std::get<PROPERTY_KEY_CALLBACK>(property)(std::get<PROPERTY_KEY_FROM>(property), info);
                    Log("run end\n");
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
        PROPERTY_KEY_FROM,
        PROPERTY_KEY_CALLBACK,
    } property_key_t;

    std::list<callback_info> m_map;
    std::mutex mCallbackMapMutex;
};
#define CallbackManagerInst CallbackManager::instance()
}
}
