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

void LogicSystem::DispatchMsg(const std::shared_ptr<LogicNode> &msg_node) {
    const uint16_t msg_id = msg_node->_recvnode->_msg_id;
    std::cout << "收到的消息ID为 : " << msg_id << std::endl;
    // _fun_callbacks 在构造函数(启动 _worker_thread 之前)就注册完了,后面只读不改,
    // 所以在锁外直接 find 也没啥线程安全问题
    auto call_back_iter = _fun_callbacks.find(msg_id);
    // 要是这个 msg_id 没注册过,说明数据不合法,直接丢掉
    if (call_back_iter == _fun_callbacks.end()) {
        return;
    }
    // 合法的话就传参调用对应的回调函数
    call_back_iter->second(
        msg_node->_session, msg_id,
        std::string(msg_node->_recvnode->_data, msg_node->_recvnode->_cur_len));
}

void LogicSystem::DealMsg() {
    for (;;) {
        std::queue<std::shared_ptr<LogicNode>> local_que;
        bool should_stop = false;
        {
            std::unique_lock<std::mutex> unique_lk(_mutex);
            // 如果没消息,那就挂着,等消息来
            while (_msg_que.empty() && !_b_stop) {
                _consume.wait(unique_lk);
            }
            // 直接把 _msg_que 和局部队列 swap 一下,只换底层指针,几乎不耗时
            // 出了这个大括号锁就自动解了,别把后面的回调和 Send 也套在锁里面
            local_que.swap(_msg_que);
            should_stop = _b_stop;
        }

        // 锁已经放了,在这里慢慢消费 local_que 里的消息
        // 就算业务回调跑得慢,网络线程往队列里塞新消息也不会被卡住,
        // 顺带也避免了 _mutex 和 CSession::_send_lock 嵌套加锁
        while (!local_que.empty()) {
            auto msg_node = std::move(local_que.front());
            local_que.pop();
            DispatchMsg(msg_node);
        }

        if (should_stop) {
            // 退出前再看一眼,要是刚才处理那批的时候又进来新消息就继续处理完,空了再退
            std::unique_lock<std::mutex> unique_lk(_mutex);
            if (_msg_que.empty()) {
                break;
            }
        }
    }
}

void LogicSystem::RegisterCallBacks() {
    _fun_callbacks[MSG_HELLO_WORLD] =
        std::bind(&LogicSystem::HelloWordCallBack, this, placeholders::_1,
                  placeholders::_2, placeholders::_3);
}

void LogicSystem::HelloWordCallBack(shared_ptr<CSession> session,
                                    uint16_t,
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
    session->Send(return_str, static_cast<uint16_t>(root["id"].asInt()));
}
