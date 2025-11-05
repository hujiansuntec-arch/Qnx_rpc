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
#include <memory>
#include <algorithm>
#include "types.h"

#include "polaris_rpc_info.pb.h"
#include "log.h"

namespace polaris {
namespace rpc {

// Null callback for operations that don't need response handling
auto null_callback = [](const polaris::rpc::info& info){};

class ChannelListener {
public:
    // Constants
    static constexpr uint32_t RAW_SIZE = 128;
    static constexpr uint32_t REP_BUFFER_SIZE = 1024 * 512;
    static constexpr uint32_t RETRY_DELAY_US = 100000; // 100ms

    // Type definitions
    struct ChannelInfo {
        struct _pulse header;
        uint8_t raw[RAW_SIZE];
    };

    struct ChannelHeader {
        struct _pulse header;
        uint32_t length;
    };

    struct ChannelMessageBuffer {
        struct _pulse header;
        uint32_t length;
        char* buffer;
        
        ChannelMessageBuffer() : buffer(nullptr), length(0) {
            memset(&header, 0, sizeof(header));
        }
    };

    enum ChannelMsgType {
        CHANNEL_MSG_CTRL    = 1,
        CHANNEL_MSG_RAW     = 2,
        CHANNEL_MSG_BUFFERLEN = 3,
    };

    enum IovIndex {
        IOV_HEADER,
        IOV_BUFFER,
        IOV_MAX
    };

    // Constructor and destructor
    ChannelListener() : mServerFd(-1) {}
    
    virtual ~ChannelListener() = default;

    // Initialization
    void Init(const std::function<void(const std::string&, const polaris::rpc::info&, polaris::rpc::info&)>& callback) {
        mCallback = callback;
    }

    // Server side - bind and start listening
    int32_t bind(const char* path) {
        std::string _path(path);
        std::thread([this, _path]() {
            runServerLoop(_path);
        }).detach();
        return 0;
    }

    // Broadcast message to all clients
    int32_t broadcast(const polaris::rpc::info& t) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        int32_t result = 0;
        
        for (auto& client : mClients) {
            ensureClientConnected(client);
            if (client.second != -1) {
                result |= sendMessage(client.second, t, null_callback);
            }
        }
        return result;
    }

    // Reconnect to server
    bool reconnect(const std::string& path, int32_t retry_count = 3) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        mServerFd = connectInternal(path.c_str(), retry_count, true, false);
        return mServerFd != -1;
    }

    // Send message to specific client
    int32_t unicast(const polaris::rpc::info& t, const std::string& spec_client,
                    std::function<void(const polaris::rpc::info& info)>&& callback) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        
        auto it = std::find_if(mClients.begin(), mClients.end(),
            [&spec_client](const auto& client) { return spec_client == client.first; });
            
        if (it == mClients.end()) {
            return -1;
        }
        
        ensureClientConnected(*it);
        if (it->second != -1) {
            return sendMessage(it->second, t, std::move(callback));
        }
        
        return -1;
    }

    // Client side - connect to server
    int32_t connect(const char* path, int32_t retry_count = 3) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        mServerFd = connectInternal(path, retry_count);
        return mServerFd;
    }

    // Client side - send message to server
    int32_t send(const polaris::rpc::info& t,
                 std::function<void(const polaris::rpc::info& info)>&& callback) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        return sendMessage(mServerFd, t, std::move(callback));
    }

private:
    // Helper: Run the server message loop
    void runServerLoop(const std::string& path) {
        pthread_setname_np(pthread_self(), path.c_str());
        auto ch = name_attach(NULL, path.c_str(), 0);
        if (!ch) {
            Log("name_attach %s failed\n", path.c_str());
            return;
        }

        while (true) {
            ChannelHeader header;
            memset(&header, 0, sizeof(header));
            struct _msg_info msginfo;
            
            int rcvid = MsgReceive(ch->chid, &header, sizeof(header), &msginfo);
            
            if (rcvid < 1) {
                handleReceiveError(path, msginfo);
                continue;
            }

            if (rcvid == 0) {
                handlePulseMessage(header);
                continue;
            }

            if (header.header.type == _IO_CONNECT) {
                handleConnectMessage(rcvid, path, msginfo);
                continue;
            }

            if (header.header.type > _IO_BASE && header.header.type <= _IO_MAX) {
                MsgError(rcvid, ENOSYS);
                continue;
            }

            handleDataMessage(rcvid, header, path, msginfo);
        }
        
        name_detach(ch, 0);
    }

    // Helper: Handle receive errors
    void handleReceiveError(const std::string& path, const struct _msg_info& msginfo) {
        Log("MsgReceive failed\n");
        auto from = createClientName(path, msginfo.pid);
        if (!from.empty()) {
            polaris::rpc::info rep;
            mCache.set_msg_cmd(COMMUNICATION_CMD_TERMINATE);
            mCallback(from, mCache, rep);
        }
    }

    // Helper: Handle pulse messages
    void handlePulseMessage(const ChannelHeader& header) {
        Log("receive Pulse:%d, %d, %d", 
            (int)header.header.code,
            (int)header.header.type, 
            (int)header.header.subtype);
            
        switch (header.header.code) {
        case _PULSE_CODE_DISCONNECT:
            ConnectDetach(header.header.scoid);
            break;
        case _PULSE_CODE_UNBLOCK:
            // Client wants to unblock
            break;
        default:
            // Other pulse codes
            break;
        }
    }

    // Helper: Handle connect messages
    void handleConnectMessage(int rcvid, const std::string& path, const struct _msg_info& msginfo) {
        MsgReply(rcvid, EOK, NULL, 0);
        auto from = createClientName(path, msginfo.pid);
        if (!from.empty()) {
            polaris::rpc::info rep;
            mCache.set_msg_cmd(COMMUNICATION_CMD_CONNECTED);
            mCallback(from, mCache, rep);
        }
    }

    // Helper: Handle data messages
    void handleDataMessage(int rcvid, const ChannelHeader& header, 
                          const std::string& path, const struct _msg_info& msginfo) {
        if (header.length == 0) {
            MsgReply(rcvid, EOK, NULL, 0);
            return;
        }

        std::unique_ptr<char[]> buffer(new char[header.length]);
        memset(buffer.get(), 0, header.length);
        
        iov_t iov;
        SETIOV(&iov, buffer.get(), header.length);
        
        long ret = MsgReadv(rcvid, &iov, 1, sizeof(header));
        if (ret < 1) {
            Log("MsgReadv failed\n");
            return;
        }
        
        MsgReply(rcvid, EOK, NULL, 0);
        
        switch (header.header.type) {
        case CHANNEL_MSG_CTRL:
            handleControlMessage(buffer.get(), header.length);
            break;
        case CHANNEL_MSG_RAW:
            handleRawMessage(buffer.get(), header.length, path, msginfo);
            break;
        default:
            break;
        }
    }

    // Helper: Handle control messages
    void handleControlMessage(const char* buffer, uint32_t length) {
        std::lock_guard<std::mutex> lock(mClientsMutex);
        mClients[std::string(buffer, length)] = -1;
    }

    // Helper: Handle raw data messages
    void handleRawMessage(const char* buffer, uint32_t length, 
                         const std::string& path, const struct _msg_info& msginfo) {
        auto from = createClientName(path, msginfo.pid);
        if (!from.empty() && parse(buffer, length)) {
            polaris::rpc::info rep;
            mCallback(from, mCache, rep);
        }
    }

    // Helper: Create client name from path and pid
    std::string createClientName(const std::string& path, pid_t pid) {
        char* name = nullptr;
        asprintf(&name, "%s_%u", path.c_str(), pid);
        std::string result;
        if (name != nullptr) {
            result = name;
            free(name);
        }
        return result;
    }

    // Helper: Ensure client is connected
    void ensureClientConnected(std::pair<const std::string, int>& client) {
        if (client.second == -1) {
            client.second = connectInternal(client.first.c_str(), 3, false);
        }
    }

    // Helper: Send protobuf message
    int32_t sendMessage(int fd, const polaris::rpc::info& t,
                       std::function<void(const polaris::rpc::info& info)>&& callback) {
        return sendInternal(fd, [&](ChannelMessageBuffer& info) {
            info.header.type = CHANNEL_MSG_RAW;
            info.length = t.ByteSize();
            info.buffer = new char[info.length];
            t.SerializeToArray(info.buffer, info.length);
        }, std::move(callback));
    }

    // Connect to a channel
    int32_t connectInternal(const char* path, int32_t retry_count = 3, 
                           bool client = true, bool should_bind = true) {
        int fd = -1;
        while (fd == -1) {
            fd = name_open(path, 0);
            if (fd == -1) {
                usleep(RETRY_DELAY_US);
                if (--retry_count == 0) {
                    Log("name_open failed %d (%s)\n", errno, strerror(errno));
                    return -1;
                }
            }
        }

        if (!client) {
            return fd;
        }

        return setupClientConnection(fd, path, should_bind);
    }

    // Setup client connection
    int32_t setupClientConnection(int fd, const char* path, bool should_bind) {
        char* client_path = nullptr;
        asprintf(&client_path, "%s_%u", path, getpid());
        
        if (client_path == nullptr) {
            return -1;
        }

        if (should_bind) {
            bind(client_path);
            Log("bind success");
        }
        
        sendInternal(fd, [&](ChannelMessageBuffer& info) {
            info.header.type = CHANNEL_MSG_CTRL;
            info.length = std::min(strlen(client_path), (size_t)RAW_SIZE);
            info.buffer = new char[info.length];
            memcpy(info.buffer, client_path, info.length);
        }, null_callback);

        free(client_path);
        return fd;
    }

    // Send internal message
    int32_t sendInternal(int fd, const std::function<void(ChannelMessageBuffer&)>& callback,
                        std::function<void(const polaris::rpc::info& info)>&& rep_callback) {
        ChannelMessageBuffer msg_buffer;
        callback(msg_buffer);

        iov_t iov[IOV_MAX];
        SETIOV(&iov[IOV_HEADER], &msg_buffer, sizeof(ChannelHeader));
        SETIOV(&iov[IOV_BUFFER], msg_buffer.buffer, msg_buffer.length);
        
        long ret = MsgSendv(fd, iov, IOV_MAX, nullptr, 0);
        if (ret < 0) {
            Log("MsgSend error %d", errno);
        }

        if (msg_buffer.buffer) {
            delete[] msg_buffer.buffer;
        }

        return ret;
    }

    // Parse protobuf message
    bool parse(const char* buffer, uint32_t bufferlen) {
        if (mCache.ParseFromArray(buffer, bufferlen)) {
            Log("parse success");
            return true;
        }
        Log("parse failed");
        return false;
    }

    // Encode message (unused, kept for compatibility)
    void encode(int rcvid, iov_t* iov, const std::function<void(ChannelMessageBuffer&)>& callback) {
        ChannelMessageBuffer info;
        callback(info);
        
        if (info.length > 0) {
            SETIOV(&iov[IOV_HEADER], &info, sizeof(ChannelHeader));
            SETIOV(&iov[IOV_BUFFER], info.buffer, info.length);
            MsgWritev(rcvid, iov, IOV_MAX, 0);
        }

        if (info.buffer) {
            delete[] info.buffer;
        }
    }

    // Decode message (unused, kept for compatibility)
    void decode(const ChannelMessageBuffer& info, polaris::rpc::info& rep_info) {
        if (info.length > 0) {
            if (rep_info.ParseFromArray(info.buffer, info.length)) {
                Log("decode success");
            } else {
                Log("decode failed");
            }
        }
    }

    // Member variables
    std::function<void(const std::string&, const polaris::rpc::info&, polaris::rpc::info&)> mCallback;
    polaris::rpc::info mCache;
    
    std::mutex mClientsMutex;
    std::map<std::string, int> mClients;
    
    int mServerFd;
};

} // namespace rpc
} // namespace polaris