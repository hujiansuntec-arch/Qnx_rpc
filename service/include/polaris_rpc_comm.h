/*
 * Copyright (C) 2015   Jeremy Chen jeremy_cz@yahoo.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <fdbus/fdbus.h>
#include <fdbus/CFdbProtoMsgBuilder.h>
#include <fdbus/cJSON/cJSON.h>
#include <fdbus/CFdbCJsonMsgBuilder.h>
#include "polaris_rpc_protocal.h"

#include "log.h"

namespace polaris {
namespace rpc {
/* Define message ID; should be the same as server. */
enum EMessageId
{
    BROADCAST,
};

class CFdbClient : public ipc::fdbus::CBaseClient
{
public:
    CFdbClient(const char *name, ipc::fdbus::CBaseWorker *worker = 0);

    /* called periodically in timer to get song information */
    void registerCallback(std::function<void(const FdbBroadCast&&)>&&);
    void get(uint32_t, const FdbBroadCast&, FdbBroadCast&);
    bool set(const FdbBroadCast&);
protected:
    /* called when connected to the server */
    void onOnline(const ipc::fdbus::CFdbOnlineInfo &info);

    /* called when disconnected from server */
    void onOffline(const ipc::fdbus::CFdbOnlineInfo &info);

    /* called when events broadcasted from server is received */
    void onBroadcast(ipc::fdbus::CBaseJob::Ptr &msg_ref);

    void onKickDog(ipc::fdbus::CBaseJob::Ptr &msg_ref);

    /* called when client call asynchronous version of invoke() and reply() is called at server */
    void onReply(ipc::fdbus::CBaseJob::Ptr &msg_ref);

    /* check if something happen... */
    void onStatus(ipc::fdbus::CBaseJob::Ptr &msg_ref
                        , int32_t error_code
                        , const char *description);
    void onInvoke(ipc::fdbus::CBaseJob::Ptr &msg_ref);
private:
    std::function<void(const FdbBroadCast&&)> mCallback;
    std::atomic<bool> m_online;
};

class PolarisRpcComm
{
public:
    PolarisRpcComm(std::function<void(const FdbBroadCast&&)>&&);
    ~PolarisRpcComm() {};
    void get(uint32_t, const FdbBroadCast&, FdbBroadCast&);
    bool set(const FdbBroadCast&);
private:
    std::shared_ptr<CFdbClient> fdbclient_;
    ipc::fdbus::CBaseWorker *worker_ptr;
    std::string server_name;
    std::string url = FDB_URL_SVC;
};
}
}
