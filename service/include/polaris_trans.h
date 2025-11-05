#pragma once

#include <map>
#include <unistd.h>
#include <fdbus/fdbus.h>
#include "log.h"

namespace polaris{
namespace trans{

class CTransferCtrl
{
public:
    std::string mFile;
    FILE *mFp;
    int32_t mTotalSize;
    int32_t mOffset;

    CTransferCtrl(const char *file_name)
        : mFile(file_name)
        , mFp(NULL)
        , mTotalSize(0)
        , mOffset(0)
    {
        mFp = fopen(mFile.c_str(), "rb");
        if (!mFp)
        {
            Log("unable to open %s!\n", mFile.c_str());
            // msg->status(msg_ref, FCP_ERR_FILE_ACCESS, "unable to open %s", mFile.c_str());
            return;
        }

        fseek (mFp, 0, SEEK_END);
        mTotalSize = (int32_t)ftell(mFp);
        rewind(mFp);
    }
    ~CTransferCtrl()
    {
        if (mFp)
        {
            Log("~CTransferCtrl \n");
            fclose(mFp);
        }
    }
};

static std::map<FdbSessionId_t, std::shared_ptr<CTransferCtrl>> m_transfer_ctrl;

class PolarisTrans {
    using callback = std::function<void(const std::string& source_, const std::string& target_, const std::string& topic_, bool comp)>;
    using req_info = std::tuple<std::string, std::string, std::string, callback>;
public:
    explicit PolarisTrans();
    ~PolarisTrans(){};

    void Init();

    virtual bool suspend() {
        return true;
    }

    virtual bool resume() {
        return true;
    }
    bool download_(const std::string& source_file, const std::string& to_file, const std::string& topic
        , const callback& func);
    bool download(const std::string& source_file, const std::string& to_file, const std::string& topic
        , const callback& func);

    struct STransferCtrl
    {
        FILE *mFp;
        std::string mFile;
        int32_t mOffset;
        int32_t mCurrentDwnProgress;
        int32_t mCurrentAniProgress;
        int32_t mTotalSize;
    };
private:
    static void on_stop_session(ipc::fdbus::CBaseJob::Ptr &msg_ref, ipc::fdbus::CFdbBaseObject *obj);
    static void on_client_connected(ipc::fdbus::CFdbBaseObject *obj, const ipc::fdbus::CFdbOnlineInfo &info, bool is_online);
    static void on_next_block(ipc::fdbus::CBaseJob::Ptr &msg_ref, ipc::fdbus::CFdbBaseObject *obj);
    static void on_start_session(ipc::fdbus::CBaseJob::Ptr &msg_ref, ipc::fdbus::CFdbBaseObject *obj);
    static void start_download(ipc::fdbus::CFdbBaseObject *obj, STransferCtrl &ctrl, ipc::fdbus::CBaseWorker *worker
        , const std::function<void(bool comp)>& func);
    static void print_progress(STransferCtrl &ctrl);
    static void on_file_block_ready(ipc::fdbus::CBaseJob::Ptr &msg_ref, ipc::fdbus::CFdbBaseObject *obj, STransferCtrl ctrl
        , const std::function<void(bool comp)>& func);
private:
    ipc::fdbus::CMsgHandleTbl msg_tbl;
    ipc::fdbus::CBaseWorker *worker;
    ipc::fdbus::CBaseServer *fcp_server;
    ipc::fdbus::CFdbBaseObject::tConnCallbackFn conn_fn;
    enum property_key {
        PROPERTY_KEY_SOURCE_FILE,
        PROPERTY_KEY_TARGET_FILE,
        PROPERTY_KEY_TOPIC,
        PROPERTY_KEY_CALLBACK,
    };
    //ipc::fdbus::CBaseClient* fcp_client;
    std::list<req_info> mReqs;
    bool do_next_ = false;
    bool running = true;
    std::mutex m_mutex_;
    std::condition_variable cv_;
};
}
}