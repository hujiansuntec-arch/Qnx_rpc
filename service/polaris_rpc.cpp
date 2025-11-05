// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#include "polaris_rpc.h"
#include "CallbackManager.h"
#include "log.h"

namespace polaris {
namespace rpc {

polaris_rpc::polaris_rpc() {
    CallbackManager::create();
    mServiceIF = std::make_shared<PolarisRpcIf>();
    mServiceIF->Init(std::bind(&polaris_rpc::onRequest, this, std::placeholders::_1, std::placeholders::_2, std::placeholders::_3));
    m_polaris_rpc_comm = std::make_shared<PolarisRpcComm>(std::bind(&polaris_rpc::onCallback, this, std::placeholders::_1));
    m_polaris_trans = std::make_shared<polaris::trans::PolarisTrans>();
}

bool polaris_rpc::suspend() {
    return true;
}

bool polaris_rpc::resume() {
    return true;
}

void polaris_rpc::onRequest(const std::string& from, const polaris::rpc::info& info, polaris::rpc::info& rep_info) {
    // Log("Rx from %s\n",
    //     from.c_str());
    FdbBroadCast req;
    switch(info.msg_cmd()) {
    case COMMUNICATION_CMD_SET:
        parse(req, info);
        m_polaris_rpc_comm->set(req);
    break;
    case COMMUNICATION_CMD_SUBSCRIBE:
        CallbackManagerInst.subscribe(info.msg_group(), info.topic(), from, [&](const std::string& from, const polaris::rpc::info& unicast_info){
            Log("unicast %s\n", from.c_str());
            mServiceIF->unicast(unicast_info, from);
        });
        break;
    case COMMUNICATION_CMD_UNSUBSCRIBE:
        CallbackManagerInst.unsubscribe(info.msg_group(), info.topic(), from);
        break;
    case COMMUNICATION_CMD_TERMINATE:
        CallbackManagerInst.terminate(from);
        break;
    case COMMUNICATION_CMD_DOWNLOAD:
        m_polaris_trans->download(info.msg_group(), info.topic(), info.payload()
            , [&](const std::string& source, const std::string& target, const std::string& topic, bool comp){
                CallbackManagerInst.run(FILE_DOWNLOAD, topic, [&](polaris::rpc::info& callback_info){
                    callback_info.set_msg_group(FILE_DOWNLOAD);
                    callback_info.set_topic(topic);
                    std::string payload(source + "\\" + target);
                    callback_info.set_msg_cmd(COMMUNICATION_CMD_UNICAST);
                    callback_info.set_payload(payload);
                });
            });
        break;
    default:
        break;
    }
}

void polaris_rpc::onCallback(const FdbBroadCast&& info) {
    CallbackManagerInst.run(info.msg_group, info.topic, [&](polaris::rpc::info& callback_info){
        parse(callback_info, std::move(info));
    });
}

void polaris_rpc::parse(FdbBroadCast &req, const polaris::rpc::info& info) {
    req.msg_group = info.msg_group();
    req.topic = info.topic();
    req.payload_buffer = info.payload();
}

void polaris_rpc::parse(polaris::rpc::info& info, const FdbBroadCast&& rep) {
    info.set_msg_group(rep.msg_group);
    info.set_topic(rep.topic);
    info.set_payload(rep.payload_buffer);
    info.set_msg_cmd(COMMUNICATION_CMD_UNICAST);
}

} // namespace communication
}
