#include "../include/LogicSystem.h"
#include <iostream>
#include <memory>
#include <mutex>
#include <ostream>
#include <string>

using namespace std;

LogicSystem::LogicSystem() : _b_stop(false) {
    // 注册逻辑处理回调函数,也就是把对应的msg_id和对应的回调函数放一起
    RegisterCallBacks();
    // 开一个逻辑线程,处理到来的逻辑事件
    _worker_thread = std::thread(&LogicSystem::DealMsg, this);
}

LogicSystem::~LogicSystem() {
    {
        // 必须持锁修改 _b_stop,否则可能出现:逻辑线程刚判断完 !_b_stop、
        // 还没进入 wait,这里就 notify 了,通知丢失,join 永远等下去
        std::lock_guard<std::mutex> lock(_mutex);
        _b_stop = true;
    }
    _consume.notify_one();
    if (_worker_thread.joinable()) {
        _worker_thread.join();
    }
}

void LogicSystem::PostMsgToQue(shared_ptr<LogicNode> msg) {
    std::unique_lock<mutex> unique_lk(_mutex);
    _msg_que.push(msg);
    if (_msg_que.size() == 1) {
        unique_lk.unlock();
        _consume.notify_one();
    }
}

void LogicSystem::DealMsg() {

    for (;;) {
        std::unique_lock<std::mutex> unique_lk(_mutex);
        // 如果没消息,那就挂着,等消息来
        while (_msg_que.empty() && !_b_stop) {
            _consume.wait(unique_lk);
        }

        if (_b_stop) {
            // _b_stop为true了,那说明逻辑处理对象被析构了,所以
            while (!_msg_que.empty()) {
                auto msg_node = _msg_que.front();
                std::cout << "接收到的消息ID为 : "
                          << msg_node->_recvnode->_msg_id << std::endl;
                // 取对应的std::pair的迭代器
                auto call_back_iter =
                    _fun_callbacks.find(msg_node->_recvnode->_msg_id);
                // 要是这个迭代器,不属于已经注册的函数里面的,那么这个数据就是不合法的,这个数据直接丢弃
                if (call_back_iter == _fun_callbacks.end()) {
                    _msg_que.pop();
                    continue;
                }
                // 要是合法,那就传入参数,生成一个函数对象
                call_back_iter->second(
                    msg_node->_session, msg_node->_recvnode->_msg_id,
                    std::string(msg_node->_recvnode->_data,
                                msg_node->_recvnode->_cur_len));
                _msg_que.pop();
            }
            break;
        }

        auto msg_node = _msg_que.front();
        cout << "收到的消息ID为 :  " << msg_node->_recvnode->_msg_id << endl;
        auto call_back_iter = _fun_callbacks.find(msg_node->_recvnode->_msg_id);
        if (call_back_iter == _fun_callbacks.end()) {
            _msg_que.pop();
            continue;
        }
        call_back_iter->second(msg_node->_session, msg_node->_recvnode->_msg_id,
                               std::string(msg_node->_recvnode->_data,
                                           msg_node->_recvnode->_cur_len));
        _msg_que.pop();
    }
}

void LogicSystem::RegisterCallBacks() {
    _fun_callbacks[MSG_HELLO_WORLD] =
        std::bind(&LogicSystem::HelloWordCallBack, this, placeholders::_1,
                  placeholders::_2, placeholders::_3);
}

void LogicSystem::HelloWordCallBack(shared_ptr<CSession> session,
                                    const short &,
                                    const string &msg_data) {
    Json::Reader reader;
    Json::Value root;
    if (!reader.parse(msg_data, root)) {
        std::cout << "消息不是合法的 JSON,直接丢弃" << std::endl;
        return;
    }
    std::cout << "收到的消息ID为 : " << root["id"].asInt()
              << " 消息数据为 : " << root["data"].asString() << endl;
    root["data"] = "服务器已收到数据 :  " + root["data"].asString();
    std::string return_str = root.toStyledString();
    session->Send(return_str, static_cast<short>(root["id"].asInt()));
}
