#pragma once

#include <stdlib.h>
#include <stdint.h>

#include <list>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <thread>

class ModuleBase {
public:
    ModuleBase() : m_running(false) {}
    
    ~ModuleBase() {
        stop();
    }
    
    using Module_task = std::function<void()>;

    void append(Module_task&& task) {
        std::lock_guard<std::mutex> _l(m_mutex);
        m_module_task_list.push_back(std::move(task));
        cv_.notify_one();
    }

    void start() {
        if (m_running) {
            return;
        }
        m_running = true;
        m_thread = std::thread([this](){
            while(m_running) {
                Module_task req;
                {
                    std::unique_lock<std::mutex> lck(m_mutex);
                    cv_.wait(lck, [this]{
                        return !m_module_task_list.empty() || !m_running;
                    });
                    
                    if (!m_running) {
                        break;
                    }
                    
                    if (!m_module_task_list.empty()) {
                        req = std::move(m_module_task_list.front());
                        m_module_task_list.pop_front();
                    }
                }
                
                if (req) {
                    req();
                }
            }
        });
    }
    
    void stop() {
        if (!m_running) {
            return;
        }
        m_running = false;
        cv_.notify_all();
        if (m_thread.joinable()) {
            m_thread.join();
        }
    }

private:
    std::mutex m_mutex;
    std::list<Module_task> m_module_task_list;
    std::thread m_thread;
    std::condition_variable cv_;
    bool m_running;
};