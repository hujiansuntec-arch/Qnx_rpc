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

#include "polaris_rpc_comm.h"
#include "CallbackManager.h"

using namespace ipc::fdbus;
static CBaseWorker main_worker;

namespace polaris {
namespace rpc {

CFdbClient::CFdbClient(const char *name, CBaseWorker *worker)
    : CBaseClient(name, worker)
    , m_online(false)
{
}
void CFdbClient::registerCallback(std::function<void(const FdbBroadCast&&)>&& callback) {
    mCallback = callback;
}

void CFdbClient::get(uint32_t id, const FdbBroadCast& req, FdbBroadCast& rep) {
    Log("get id:%d!\n", id);
    CFdbParcelableBuilder builder(req);
    auto msg = new CFdbMessage(id);
    CBaseJob::Ptr msg_ref(msg);
    invoke(msg_ref, builder);

    CFdbParcelableParser parser(rep);
    if (!msg->deserialize(parser))
    {
        Log("getsong: unable to parse resp!\n");
        //msg->status(msg_ref, FCP_ERR_DATA, "bad data format");
        return;
    }
}

bool CFdbClient::set(const FdbBroadCast& req) {
    if(m_online.load(std::memory_order_relaxed)) {
        CFdbParcelableBuilder builder(req);
        //invoke(id, builder);
        broadcast(BROADCAST, builder);
        return true;
    }
    return false;
}

void CFdbClient::onInvoke(CBaseJob::Ptr &msg_ref) {
    auto msg = castToMessage<CBaseMessage *>(msg_ref);
}

/* called when connected to the server */
void CFdbClient::onOnline(const CFdbOnlineInfo &info)
{
    Log("client session online: %d, secure: %d\n", info.mSid, info.mQOS);
    m_online.store(true, std::memory_order_relaxed);
    /* add all events to subscribe list */
    CFdbMsgSubscribeList subscribe_list;
    subscribe_list.addNotifyItem(BROADCAST);
    /* subscribe them, leading to onSubscribe() to be called at server */
    subscribe(subscribe_list, 0, info.mQOS);
}

/* called when disconnected from server */
void CFdbClient::onOffline(const CFdbOnlineInfo &info)
{
    m_online.store(false, std::memory_order_relaxed);
    Log("client session shutdown: %d, secure: %d\n", info.mSid, info.mQOS);
}

/* called when events broadcasted from server is received */
void CFdbClient::onBroadcast(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CBaseMessage *>(msg_ref);
    const char *sender_name = msg->senderName().c_str();
    static int32_t elapse_time = 0;
    switch (msg->code())
    {
        case BROADCAST:
        {
            /*
             * recover protocol buffer from incoming package
             * it should match the type sent from client
             */
            FdbBroadCast rep;
            CFdbParcelableParser parser(rep);
            if (!msg->deserialize(parser))
            {
                printf("%s: unable to parse request!\n", sender_name);
                msg->status(msg_ref, POLARIS_ERR_DATA, "bad data format");
                return;
            }
            mCallback(std::move(rep));
        }
        break;
        default:
        break;
    }
}

void CFdbClient::onKickDog(CBaseJob::Ptr &msg_ref)
{
    CFdbMessage::kickDog(msg_ref, worker(), [](CBaseJob::Ptr &msg_ref)
    {
        CFdbMessage::feedDog(msg_ref);
    });
}

/* called when client call asynchronous version of invoke() and reply() is called at server */
void CFdbClient::onReply(CBaseJob::Ptr &msg_ref)
{
}

/* check if something happen... */
void CFdbClient::onStatus(CBaseJob::Ptr &msg_ref
                    , int32_t error_code
                    , const char *description)
{
    auto msg = castToMessage<CBaseMessage *>(msg_ref);
    if (msg->isSubscribe())
    {
        if (msg->isError())
        {
        }
        else
        {
            Log("subscribe is ok! sn: %d is received.\n", msg->sn());
        }
    }
    Log("Reason: %s\n", description);
}

/* called when client call subscribe() to register message */
void onSubscribe(CBaseJob::Ptr &msg_ref)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    const CFdbMsgSubscribeItem *sub_item;
    /* iterate all message id subscribed */
    FDB_BEGIN_FOREACH_SIGNAL(msg, sub_item)
    {
    }
    FDB_END_FOREACH_SIGNAL()
}

PolarisRpcComm::PolarisRpcComm(std::function<void(const FdbBroadCast&&)>&& callback) 
    :fdbclient_(NULL) {
    FDB_LOG_D("PolarisRpcComm");
    FDB_CONTEXT->start();
    fdbLogAppendLineEnd(true);
    FDB_CONTEXT->registerNsWatchdogListener([](const tNsWatchdogList &dropped_list)
        {
            for (auto it = dropped_list.begin(); it != dropped_list.end(); ++it)
            {
                FDB_LOG_F("Error!!! Endpoint drops - name: %s, pid: %d\n", it->mClientName.c_str(), it->mPid);
            }
        });
    worker_ptr = &main_worker;
    /* start worker thread */
    worker_ptr->start();
    server_name = "polaris_rpc";
    url += server_name;
    server_name += "_client";
    FDB_LOG_D("fdb_test_client server_name:%s", server_name.c_str());
    fdbclient_ = std::make_shared<CFdbClient>(server_name.c_str(), worker_ptr);
    fdbclient_->registerCallback(std::move(callback));
    fdbclient_->enableReconnect(true);
    fdbclient_->enableUDP(true);
    fdbclient_->enableTimeStamp(true);
    auto status = fdbclient_->connect(url.c_str(), 5000);
    FDB_LOG_D("fdb_test_client connect status:%d", status == CONNECTED ? true : false);
}

void PolarisRpcComm::get(uint32_t id, const FdbBroadCast& req, FdbBroadCast& rep) {
    fdbclient_->get(id, req, rep);
}

bool PolarisRpcComm::set(const FdbBroadCast& req) {
    return fdbclient_->set(req);
}
}
}
