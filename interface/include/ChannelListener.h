// Copyright (c) 2021 Baidu.com, Inc. All Rights Reserved

#pragma once

extern "C" {
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <unistd.h>
}

#include <map>
#include <thread>
#include <functional>
#include <mutex>
#include <type_traits>
#include <string>
#include "types.h"

#include "polaris_rpc_info.pb.h"
#include "log.h"

namespace polaris {
namespace rpc {
auto null_callback = [](const polaris::rpc::info& info){};
class ChannelListener {
public:
    static constexpr uint32_t RAW_SIZE = 128;
    static constexpr uint32_t REP_BUFFER_SIZE = 1024 * 512;

    typedef union {
        uint8_t raw[RAW_SIZE];
    } _channel_info_t;

    typedef struct {
        struct _pulse    header;
        _channel_info_t  payload;
    } channel_info_t;

    typedef struct {
        struct _pulse    header;
        uint32_t  length;
    } channel_header_t;

    typedef struct {
        struct _pulse    header;
        uint32_t  length;
        char* buffer;
    } channel_msgbuffer_t;

    enum channel_msg_t {
        CHANNEL_MSG_CTRL    = 1,
        CHANNEL_MSG_RAW     = 2,
        CHANNEL_MSG_BUFFERLEN = 3,
    };

    enum {
        IOV_HEADER,
        IOV_BUFFER,
        IOV_MAX
    };

    explicit ChannelListener()
    {
    }

    void Init(const std::function<void(const std::string&, const polaris::rpc::info&, polaris::rpc::info&)>& callback) {
        mCallback = callback;
    }

    virtual ~ChannelListener() = default;

    // server side
    int32_t bind(const char* path) {
        std::string _path(path);
        std::thread([&, _path] () {
            pthread_setname_np(pthread_self(), _path.c_str());
            auto ch = name_attach(NULL, _path.c_str(), 0);
            if (!ch) {
                Log("name_attach %s failed\n", _path.c_str());
                return;
            }

            while (1) {
                int rcvid = -1;
                struct _msg_info msginfo;
                
                channel_header_t header;
                memset(&header, 0, sizeof(header));
                rcvid = MsgReceive(ch->chid, &header, sizeof(header), &msginfo);
                
                if (rcvid < 1) {
                    Log("MsgReceive failed\n");
                    char* from = NULL;
                    asprintf(&from, "%s_%u", _path.c_str(), msginfo.pid);
                    if (nullptr != from) {
                        polaris::rpc::info rep;
                        mCache.set_msg_cmd(COMMUNICATION_CMD_TERMINATE);
                        mCallback(std::string(from), mCache, rep);
                        free(from);
                    }
                    continue;
                }

                if (rcvid == 0) {/* Pulse received */
                    Log("receive Pulse:%d, %d, %d", (int)header.header.code,
                                        (int)header.header.type, (int)header.header.subtype);
                    switch (header.header.code) {
                    case _PULSE_CODE_DISCONNECT:
                        /*
                            * A client disconnected all its connections (called
                            * name_close() for each name_open() of our name) or
                            * terminated
                            */
                        ConnectDetach(header.header.scoid);
                        break;
                    case _PULSE_CODE_UNBLOCK:
                        /*
                            * REPLY blocked client wants to unblock (was hit by
                            * a signal or timed out).  It's up to you if you
                            * reply now or later.
                            */
                        break;
                    default:
                        /*
                            * A pulse sent by one of your processes or a
                            * _PULSE_CODE_COIDDEATH or _PULSE_CODE_THREADDEATH
                            * from the kernel?
                            */
                        break;
                    }
                    continue;
                }

                /* If the Global Name Service (gns) is running, name_open()
                    sends a connect message. The server  must EOK it. */
                if (header.header.type == _IO_CONNECT) {
                    MsgReply(rcvid, EOK, NULL, 0);
                    char* from = NULL;
                    asprintf(&from, "%s_%u", _path.c_str(), msginfo.pid);
                    if (nullptr != from) {
                        polaris::rpc::info rep;
                        mCache.set_msg_cmd(COMMUNICATION_CMD_CONNECTED);
                        mCallback(std::string(from), mCache, rep);
                        free(from);
                    }
                    continue;
                }

                /* Some other I/O message was received; reject it */
                if (header.header.type > _IO_BASE && header.header.type <= _IO_MAX) {
                    MsgError(rcvid, ENOSYS);
                    continue;
                }

                uint32_t bufferlen = header.length;
                
                if(bufferlen > 0) {
                    iov_t iov;

                    char* buffer = new char[bufferlen];;
                    memset(buffer, 0, bufferlen);
                    SETIOV(&iov, buffer, bufferlen);
                    long ret = MsgReadv(rcvid, &iov, 1, sizeof(header));
                    if (ret < 1) {
                        Log("MsgReceive failed\n");
                        if(buffer) {
                            delete buffer;
                            buffer = nullptr;
                        }
                        continue;
                    }
                    MsgReply(rcvid, EOK, NULL, 0);
                    switch (header.header.type) {
                    case CHANNEL_MSG_CTRL: {
                        std::lock_guard<std::mutex> lock(mClientsMutex);
                        mClients[std::string((const char*)(buffer), bufferlen)] = -1;
                        } break; // break switch
                    case CHANNEL_MSG_RAW: {
                        char* from = NULL;
                        asprintf(&from, "%s_%u", _path.c_str(), msginfo.pid);
                        if (nullptr != from) {
                            if(parse(buffer, bufferlen)) {
                                polaris::rpc::info rep;
                                mCallback(std::string(from), mCache, rep);
                            }
                            free(from);
                        }
                        if(buffer) {
                            delete buffer;
                            buffer = nullptr;
                        }
                        } break; // break switch
                    default:
                        break;
                    }
                }
                else {
                    MsgReply(rcvid, EOK, NULL, 0);
                }
            }
            name_detach(ch, 0);
        }).detach();
        return 0;
    }

    int32_t broadcast(const polaris::rpc::info& t) {
        std::lock_guard<std::mutex> lock(mClientsMutex);

        int32_t r = 0;
        for (auto& client : mClients) {
            if (-1 == client.second) {
                client.second = connectInternal(client.first.c_str(), 3, false);
            }
            if (-1 != client.second) {
                r |= sendInternal(client.second, [&] (channel_msgbuffer_t& info) {
                    info.header.type = CHANNEL_MSG_RAW;
                    info.buffer = new char[t.ByteSize()];
                    info.length = t.ByteSize();
                    t.SerializeToArray(info.buffer, t.ByteSize());
                    Log("CHANNEL_MSG_RAW bytes:%d", t.ByteSize());
                }, null_callback);
            }
        }
        return r;
    }

    bool reconnect(const std::string& path, int32_t retry_count = 3) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        mServerFd = connectInternal_(path.c_str(), retry_count);
        return mServerFd == -1 ? false : true;
    }

    int32_t unicast(const polaris::rpc::info& t, const std::string& spec_client
        , std::function<void(const polaris::rpc::info& info)>&& callback) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        for (auto& client : mClients) {
            if (spec_client == client.first) {
                if (-1 == client.second) {
                    client.second = connectInternal(client.first.c_str(), 3, false);
                }
                if (-1 != client.second) {
                    return sendInternal(client.second, [&] (channel_msgbuffer_t& info) {
                        info.header.type = CHANNEL_MSG_RAW;
                        info.buffer = new char[t.ByteSize()];
                        info.length = t.ByteSize();
                        t.SerializeToArray(info.buffer, t.ByteSize());
                        Log("unicast CHANNEL_MSG_RAW bytes:%d", t.ByteSize());
                    }, std::move(callback));
                }
                else {
                    return -1;
                }
            }
        }
        return -1;
    }

    // client side
    int32_t connect(const char* path, int32_t retry_count = 3) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        mServerFd = connectInternal(path, retry_count);
        return mServerFd;
    }

    int32_t send(const polaris::rpc::info& t
        , std::function<void(const polaris::rpc::info& info)>&& callback) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        return sendInternal(mServerFd, [&] (channel_msgbuffer_t& info) {
            info.header.type = CHANNEL_MSG_RAW;
            info.buffer = new char[t.ByteSize()];
            info.length = t.ByteSize();
            t.SerializeToArray(info.buffer, t.ByteSize());
        }, std::move(callback));
    }

private:

    int32_t connectInternal(const char* path, int32_t retry_count = 3, bool client = true) {
        int fd = -1;
        while (-1 == fd) {
            fd = name_open(path, 0);
            usleep(100000); // 100ms
            if (! --retry_count) {
                Log("name_open failed %d (%s)\n ", errno, strerror(errno));
                return -1;
            }
        }

        if (!client) { // server side don't need to send CHANNEL_MSG_CTRL to client
            return fd; 
        }

        char* _path = NULL;
        asprintf(&_path, "%s_%u", path, getpid());
        if (NULL != _path) {
            bind(_path);
            Log("bind success");
            sendInternal(fd, [&] (channel_msgbuffer_t& info) {
                info.header.type = CHANNEL_MSG_CTRL;
                info.length = strlen(_path) < RAW_SIZE ? strlen(_path) : RAW_SIZE;
                info.buffer = new char[info.length];
                memcpy(info.buffer, _path, info.length);
            }, null_callback);

            free(_path);
            return fd;
        }

        return -1;
    }

    int32_t connectInternal_(const char* path, int32_t retry_count = 3, bool client = true) {
        int fd = -1;
        while (-1 == fd) {
            fd = name_open(path, 0);
            usleep(100000); // 100ms
            if (! --retry_count) {
                Log("name_open failed %d (%s)\n ", errno, strerror(errno));
                return -1;
            }
        }

        if (!client) { // server side don't need to send CHANNEL_MSG_CTRL to client
            return fd;
        }

        char* _path = NULL;
        asprintf(&_path, "%s_%u", path, getpid());
        if (NULL != _path) {
            Log("bind success");
            sendInternal(fd, [&] (channel_msgbuffer_t& info) {
                info.header.type = CHANNEL_MSG_CTRL;
                info.length = strlen(_path) < RAW_SIZE ? strlen(_path) : RAW_SIZE;
                info.buffer = new char[info.length];
                memcpy(info.buffer, _path, info.length);
            }, null_callback);

            free(_path);
            return fd;
        }

        return -1;
    }

    int32_t sendInternal(int fd, const std::function<void(channel_msgbuffer_t&)>& callback
        , std::function<void(const polaris::rpc::info& info)>&& rep_callback) {

        channel_msgbuffer_t info;

        memset(&info, 0, sizeof(info));

        callback(info);

        iov_t iov[IOV_MAX];

        SETIOV(&iov[IOV_HEADER], &info, sizeof(channel_header_t));
        SETIOV(&iov[IOV_BUFFER], info.buffer, info.length);
        long ret = MsgSendv(fd, iov, IOV_MAX, nullptr, 0);
        if(ret < 0) {
            Log("MsgSend error %s", errno);
        }

        if(info.buffer) {
            delete info.buffer;
            info.buffer = nullptr;
        }

        return ret;
    }

    bool parse(const char* buffer, uint32_t bufferlen) {
        //Log("parse start bufferlen:%d", bufferlen);
        // for(int i = 0; i < bufferlen; ++i) {
        //     Log("parse buffer[%d][%02x]", i, buffer[i]);
        // }
        if(mCache.ParseFromArray(buffer, bufferlen)) {
            Log("parse success");
        }
        else
        {
            Log("parse failed");
            return false;
        }
        return true;
    }

    void encode(int rcvid, iov_t* iov, const std::function<void(channel_msgbuffer_t&)>& callback) {
        channel_msgbuffer_t info;
        memset(&info, 0, sizeof(info));

        callback(info);
        if(info.length > 0) {
            SETIOV(&iov[IOV_HEADER], &info, sizeof(channel_header_t));
            SETIOV(&iov[IOV_BUFFER], info.buffer, info.length);
            MsgWritev(rcvid, iov, IOV_MAX, 0);
        }

        if(info.buffer) {
            delete info.buffer;
            info.buffer = nullptr;
        }
    }

    void decode(const channel_msgbuffer_t& info, polaris::rpc::info& rep_info) {
        if(info.length > 0) {
            if(rep_info.ParseFromArray(info.buffer, info.length)) {
                Log("decode success");
            }
            else
            {
                Log("decode failed");
            }
        }
    }

private:

    std::function<void(const std::string&, const polaris::rpc::info&, polaris::rpc::info&)> mCallback;
    polaris::rpc::info mCache;

    std::mutex                 mClientsMutex;
    std::map<std::string, int> mClients;

    // client side
    int mServerFd = -1;
};

} // namespace rpc
} // namespace polaris