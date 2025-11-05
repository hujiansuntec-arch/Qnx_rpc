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

#include "polaris_trans_protocal.h"
#include "polaris_trans.h"
#include <sys/stat.h>
#include <thread>

using namespace std::placeholders;
using namespace ipc::fdbus;
namespace polaris{
namespace trans{

void PolarisTrans::on_start_session(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    const char *sender_name = msg->senderName().c_str();

    auto it = m_transfer_ctrl.find(msg->session());
    if (it != m_transfer_ctrl.end())
    {
        msg->status(msg_ref, FCP_ERR_BUSY, "A download session is on-going!");
        return;
    }

    FcpStartSessionReq req;
    CFdbParcelableParser parser(req);
    if (!msg->deserialize(parser))
    {
        Log("%s: unable to parse request!\n", sender_name);
        msg->status(msg_ref, FCP_ERR_DATA, "bad data format");
        return;
    }

    auto ret = m_transfer_ctrl.emplace(msg->session(),
                          std::make_shared<CTransferCtrl>(req.mFileName.c_str()));

    auto it1 = m_transfer_ctrl.find(msg->session());
    if (it1 == m_transfer_ctrl.end())
    {
        msg->statusf(msg_ref, FCP_ERR_FILE_ACCESS, "unable to open %s", req.mFileName.c_str());
        return;
    }
    auto ctrl = it1->second;

    FcpStartSessionRep rep;
    rep.mErrorCode = FCP_ERR_OK;
    rep.mTotalSize = ctrl->mTotalSize;
    CFdbParcelableBuilder builder(rep);
    msg->reply(msg_ref, builder);
}

void PolarisTrans::on_next_block(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    const char *sender_name = msg->senderName().c_str();

    auto it = m_transfer_ctrl.find(msg->session());
    if (it == m_transfer_ctrl.end())
    {
        msg->status(msg_ref, FCP_ERR_IDLE, "No download session is on-going");
        return;
    }

    FcpNextBlockReq req;
    CFdbParcelableParser parser(req);
    if (!msg->deserialize(parser))
    {
        Log("%s: unable to parse request!\n", sender_name);
        msg->status(msg_ref, FCP_ERR_DATA, "bad data format");
        m_transfer_ctrl.erase(it);
        return;
    }

    auto ctrl = it->second;
    if (req.mOffset != ctrl->mOffset)
    {
        Log("%s: Download progress doesn't match! Client: %d, Server: %d\n",
                sender_name, req.mOffset, ctrl->mOffset);
        msg->status(msg_ref, FCP_ERR_TRANSFER, "transfer progress doesn't match");
        m_transfer_ctrl.erase(it);
        return;
    }

    int32_t transfer_size = req.mSize;
    int32_t remain_size = ctrl->mTotalSize - ctrl->mOffset;
    if (transfer_size > remain_size)
    {
        transfer_size = remain_size;
    }
    if (transfer_size > FCP_MAX_BLOCK_SIZE)
    {
        transfer_size = FCP_MAX_BLOCK_SIZE;
    }

    uint8_t buffer[FCP_MAX_BLOCK_SIZE];
    fread(buffer, transfer_size, 1, ctrl->mFp);

    ctrl->mOffset += transfer_size;
    if (ctrl->mOffset >= ctrl->mTotalSize)
    {
        Log("%s: Transfer of file %s done!\n", sender_name, ctrl->mFile.c_str());
        m_transfer_ctrl.erase(it);
    }

    msg->reply(msg_ref, buffer, transfer_size);
}

void PolarisTrans::on_stop_session(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj)
{
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    auto it = m_transfer_ctrl.find(msg->session());
    if (it == m_transfer_ctrl.end())
    {
        msg->status(msg_ref, FCP_ERR_IDLE, "No download session is on-going");
        return;
    }

    m_transfer_ctrl.erase(it);
}

void PolarisTrans::on_client_connected(CFdbBaseObject *obj, const CFdbOnlineInfo &info, bool is_online)
{
    if (!is_online)
    {
        auto it = m_transfer_ctrl.find(info.mSid);
        if (it != m_transfer_ctrl.end())
        {
            m_transfer_ctrl.erase(it);
        }
    }
}

PolarisTrans::PolarisTrans()
    : do_next_(true) {
    std::thread([this](){
        Log("create PolarisTrans");
        fcp_server = new CBaseServer("file server");
        fcp_server->createSSL("", "", "");
        worker = CBaseWorker::create("file server");
        conn_fn = std::bind(&PolarisTrans::on_client_connected, _1, _2, _3);
        fcp_server->registerConnNotification(conn_fn, worker);

        msg_tbl.add(FCP_MSG_START_SESSION_REQ, std::bind(&PolarisTrans::on_start_session, _1, _2), worker);
        msg_tbl.add(FCP_MSG_STOP_SESSION_REQ, std::bind(&PolarisTrans::on_stop_session, _1, _2), worker);
        msg_tbl.add(FCP_MSG_NEXT_BLOCK, std::bind(&PolarisTrans::on_next_block, _1, _2), worker);
        fcp_server->registerMsgHandle(msg_tbl);

        std::string fcp_url;
        ipc::fdbus::CBaseSocketFactory::buildUrl(fcp_url, FCP_SERVER_NAME);
        fcp_server->bind(fcp_url.c_str());
        while(running) {
            {
                std::unique_lock<std::mutex> lck(m_mutex_);
                cv_.wait(lck, [&]{
                    return (!mReqs.empty() && do_next_);
                });
                auto req = mReqs.front();
                mReqs.pop_front();
                do_next_ = !download_(std::get<PROPERTY_KEY_SOURCE_FILE>(req).c_str()
                    , std::get<PROPERTY_KEY_TARGET_FILE>(req).c_str(), std::get<PROPERTY_KEY_TOPIC>(req).c_str()
                    , std::get<PROPERTY_KEY_CALLBACK>(req));
            }
        }
        return false;
    }).detach();
}

static int32_t fcp_default_block_size = 1400;
static int32_t fcp_nr_download_progress = 80;
static int32_t fcp_nr_animation_progress = fcp_nr_download_progress << 3;

void PolarisTrans::print_progress(STransferCtrl &ctrl)
{
    auto unit = ctrl.mTotalSize / fcp_nr_animation_progress;
    if (!unit)
    {
        return;
    }
    auto next_progress = ctrl.mOffset / unit;
    if (next_progress <= ctrl.mCurrentAniProgress)
    {
        return;
    }
    ctrl.mCurrentAniProgress = next_progress;
    static const char *running_animation[] = {"|", "/", "-", "\\"};
    auto animation_mark = ctrl.mCurrentAniProgress % Fdb_Num_Elems(running_animation);

    unit = ctrl.mTotalSize / fcp_nr_download_progress;
    next_progress = unit ?  ctrl.mOffset / unit : 0;
    ctrl.mCurrentDwnProgress = next_progress;

    auto nr_space_char = fcp_nr_download_progress - ctrl.mCurrentDwnProgress;
    std::string str_to_print = std::string(ctrl.mCurrentDwnProgress, '>') +
                               std::string(nr_space_char, ' ') +
                               running_animation[animation_mark];
    Log("%s\r", str_to_print.c_str());
    fflush(stdout);
}

void PolarisTrans::on_file_block_ready(CBaseJob::Ptr &msg_ref, CFdbBaseObject *obj, STransferCtrl ctrl
    , const std::function<void(bool comp)>& func) {
    auto msg = castToMessage<CFdbMessage *>(msg_ref);
    if (msg->isStatus())
    {
        Log("\n");
        int32_t error_code;
        std::string reason;
        if (msg->decodeStatus(error_code, reason))
        {
            Log("Fail! status is received. Code: %d; reason: %s\n", error_code, reason.c_str());
        }
        fclose(ctrl.mFp);
        func(false);
        return;
    }
    int32_t block_size = msg->getPayloadSize();
    auto size_remain = ctrl.mTotalSize - ctrl.mOffset;
    if (block_size > size_remain)
    {
        Log("\nFail! bad block size received: block size: %d; remain size: %d\n", block_size, size_remain);
        func(false);
        return;
    }

    fwrite(msg->getPayloadBuffer(), 1, msg->getPayloadSize(), ctrl.mFp);

    ctrl.mOffset += block_size;

    print_progress(ctrl);
    Log("ctrl.mOffset:%d ctrl.mTotalSize:%d", ctrl.mOffset, ctrl.mTotalSize);
    if (ctrl.mOffset >= ctrl.mTotalSize)
    {
        Log("\nSuccess!!!! File %s is downloaded.\n", ctrl.mFile.c_str());
        fclose(ctrl.mFp);
        func(true);
        return;
    }

    start_download(obj, ctrl, msg->worker(), func);
}

void PolarisTrans::start_download(CFdbBaseObject *obj, STransferCtrl &ctrl, CBaseWorker *worker
    , const std::function<void(bool comp)>& func) {
    CFdbBaseObject::tInvokeCallbackFn callback = std::bind(&on_file_block_ready, _1, _2, ctrl, func);
    FcpNextBlockReq req;
    req.mOffset = ctrl.mOffset;
    req.mSize = FCP_MAX_BLOCK_SIZE;
    CFdbParcelableBuilder builder(req);
    obj->invoke(FCP_MSG_NEXT_BLOCK, builder, callback, worker);
}

bool PolarisTrans::download(const std::string& source_file, const std::string& to_file
    , const std::string& topic
    , const callback& func) {
    Log("%s source_file:%s to_file:%s", __func__, source_file.c_str(), to_file.c_str());
    std::unique_lock<std::mutex> lck(m_mutex_);
    mReqs.push_back({source_file, to_file, topic, func});
    cv_.notify_one();
    return true;
}

bool PolarisTrans::download_(const std::string& source_file, const std::string& to_file
    , const std::string& topic
    , const callback& func) {
    Log("%s source_file:%s to_file:%s", __func__, source_file.c_str(), to_file.c_str());
    if (!source_file.c_str())
    {
        Log("Fail! -f source_file shall be specified!\n");
        return false;
    }

    FILE *fp = 0;
    std::string std_to_file;
    std::string dir;
    std::string std_source_file(to_file);

    // creat target dir
    while(1) {
        std::size_t found = 0;
        found = std_source_file.find_first_of(FDB_PATH_SEPARATOR);
        if (found == std::string::npos)
        {
            break;
        }
        else
        {
            dir += std_source_file.substr(0, found + 1);
            std_source_file = std_source_file.substr(found + 1);
        }
        if(0 != access(dir.c_str(), 0)) {
            if(mkdir(dir.c_str(), S_IRUSR | S_IWUSR | S_IRGRP | S_IWGRP | S_IROTH | S_IWOTH) == -1) {
                Log("Fail! mkdir %s error:%s\n", dir.c_str(), strerror(errno));
            }
        }
    }

    fp = fopen(to_file.c_str(), "wb+");
    if (!fp)
    {
        Log("Fail! Cannot open file to write: %s error:%s\n", to_file.c_str(), strerror(errno));
        return false;
    }

    FcpStartSessionReq start_session_req;
    start_session_req.mFileName = source_file.c_str();
    CFdbParcelableBuilder builder(start_session_req);
    auto msg = new CFdbMessage(FCP_MSG_START_SESSION_REQ);
    CBaseJob::Ptr msg_ref(msg);
    fcp_server->invoke(msg_ref, builder);
    if (msg->isStatus())
    {
        int32_t error_code;
        std::string reason;
        if (msg->decodeStatus(error_code, reason))
        {
            Log("Fail! Status is received. Code: %d; reason: %s\n", error_code, reason.c_str());
        }
        return false;
    }
    FcpStartSessionRep reply;
    CFdbParcelableParser parser(reply);
    if (!msg->deserialize(parser))
    {
        Log("Fail! Unable to parse reply to start session.\n");
        return false;
    }

    STransferCtrl ctrl = {fp,std_to_file, 0, 0, 0, reply.mTotalSize};

    start_download((CFdbBaseObject *)fcp_server, ctrl, worker, [&, source_file, to_file, topic](bool comp){
        std::unique_lock<std::mutex> lck(m_mutex_);
        func(source_file, to_file , topic, comp);
        do_next_ = true;
        cv_.notify_one();
    });
    return true;
}
}}
