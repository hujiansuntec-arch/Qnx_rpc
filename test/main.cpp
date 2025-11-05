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

#include <thread>
#include <unistd.h>
#include "polaris_rpc/proxy.h"
#include "polaris_rpc_info.pb.h"
#include "common.base.Example.pb.h"

#include "polaris_core/polaris_core.h"

#define LOG_TAG "polaris_rpc_test"
#define Log(...) LOGI(LOG_TAG, __VA_ARGS__)

int main(int argc, char const *argv[])
{
    NFdbExample::SongId song_id;
    std::string payload;
    song_id.set_id(1234);
    song_id.SerializeToString(&payload);

    polaris::rpc::communicationIF()->subscribe("CC_test", {}, [](const std::string& msg_group, const std::string& topic, const uint8_t* payload, size_t size){
        Log("get rep msg_group:%s topic:%s!\n", msg_group.c_str(), topic.c_str());
        NFdbExample::NowPlayingDetails now_playing;
        if(now_playing.ParseFromString(std::string((const char*)payload, size)))
        {
            auto artist = now_playing.artist().c_str();
            auto album = now_playing.album().c_str();
            auto genre = now_playing.genre().c_str();
            auto title = now_playing.title().c_str();
            auto file_name = "";
            if (now_playing.has_file_name())
            {
                file_name = now_playing.file_name().c_str();
            }
            auto folder_name = "";
            if (now_playing.has_folder_name())
            {
                folder_name = now_playing.folder_name().c_str();
            }
            int32_t elapse_time = now_playing.elapse_time();
            Log("sync reply - artist: %s, album: %s, genre: %s, title: %s, file name: %s, folder name: %s, elapse time: %d\n",
                        artist, album, genre, title, file_name, folder_name, elapse_time);
        }
        else
        {
            Log("Error! Unable to decode message!!!\n");
        }
    });
    polaris::rpc::communicationIF()->subscribe(FILE_DOWNLOAD, {}, [](const std::string& msg_group, const std::string& topic, const uint8_t* payload, size_t size){
        Log("FILE_DOWNLOAD msg_group:%s topic:%s! payload:%s\n", msg_group.c_str(), topic.c_str(), payload);
    });
    if(argc >= 2) {
        polaris::rpc::communicationIF()->download(argv[1], argv[2]);
    }
    while(1){
        // polaris::rpc::communicationIF()->request("CC_test", "CC_topic", (const uint8_t*)payload.c_str(), payload.length());
        //     sleep(1);
        }
    return 0;
}
