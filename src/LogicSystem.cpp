#include "../include/LogicSystem.h"
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <ostream>
#include <string>

using namespace std;

namespace {
// 用新版 Json::CharReaderBuilder 解析 JSON,顺手校验根节点必须是 JSON 对象({})
bool ParseJsonObject(const std::string &raw, Json::Value &root,
                     std::string &err) {
    Json::CharReaderBuilder builder;
    builder["collectComments"] = false;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    if (!reader->parse(raw.data(), raw.data() + raw.size(), &root, &err)) {
        return false;
    }
    if (!root.isObject()) {
        err = "JSON 根节点不是对象";
        return false;
    }
    return true;
}

// 序列化成紧凑 UTF-8 JSON(不带多余换行缩进,也不把中文转义成 \uXXXX,更省带宽)
std::string SerializeJson(const Json::Value &root) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    writer["emitUTF8"] = true;
    return Json::writeString(writer, root);
}
} // namespace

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
    if (!msg_node || !msg_node->_recvnode || !msg_node->_session) {
        return;
    }
    const uint16_t msg_id = msg_node->_recvnode->_msg_id;
    std::cout << "收到的消息ID为 : " << msg_id << std::endl;
    // _fun_callbacks 在构造函数(启动 _worker_thread 之前)就注册完了,后面只读不改,
    // 所以在锁外直接 find 也没啥线程安全问题
    auto call_back_iter = _fun_callbacks.find(msg_id);
    // 要是这个 msg_id 没注册过,说明数据不合法,直接丢掉
    if (call_back_iter == _fun_callbacks.end()) {
        return;
    }
    // 给业务回调套一层异常隔离:就算某条消息触发了异常,也只丢这一条,
    // 不会让未捕获异常逃出工作线程触发 std::terminate 把整个服务器干挂
    try {
        call_back_iter->second(
            msg_node->_session, msg_id,
            std::string(msg_node->_recvnode->_data,
                        msg_node->_recvnode->_cur_len));
    } catch (const std::exception &e) {
        std::cout << "处理消息(ID=" << msg_id << ")时抛异常 : " << e.what()
                  << std::endl;
    } catch (...) {
        std::cout << "处理消息(ID=" << msg_id << ")时抛未知异常,已拦截"
                  << std::endl;
    }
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
    Json::Value root;
    std::string parse_err;
    if (!ParseJsonObject(msg_data, root, parse_err)) {
        std::cout << "消息不是合法的 JSON 对象,直接丢弃 : " << parse_err
                  << std::endl;
        return;
    }

    // 校验字段存在性和类型,防止客户端发 {"id":"abc"} / {"id":-1} / {"data":123}
    // 导致 JsonCpp 的 asUInt()/asString() 抛异常或数值越界
    if (!root.isMember("id") || !root["id"].isUInt() ||
        root["id"].asUInt() > std::numeric_limits<uint16_t>::max()) {
        std::cout << "消息字段 id 缺失或类型/范围不合法,直接丢弃" << std::endl;
        return;
    }
    if (!root.isMember("data") || !root["data"].isString()) {
        std::cout << "消息字段 data 缺失或不是字符串,直接丢弃" << std::endl;
        return;
    }

    const uint16_t reply_id = static_cast<uint16_t>(root["id"].asUInt());
    const std::string payload_data = root["data"].asString();
    std::cout << "收到的消息ID为 : " << reply_id
              << " 消息数据为 : " << payload_data << endl;
    root["data"] = "服务器已收到数据 :  " + payload_data;
    const std::string return_str = SerializeJson(root);
    session->Send(return_str, reply_id);
}
