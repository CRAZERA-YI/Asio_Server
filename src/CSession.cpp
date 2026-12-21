#include "../include/CSession.h"
#include "../include/CServer.h"
#include "../include/LogicSystem.h"
#include "../include/const.h"
#include <algorithm>
#include <boost/asio/buffer.hpp>
#include <boost/asio/detail/socket_ops.hpp>
#include <boost/asio/write.hpp>
#include <boost/system/error_code.hpp>
#include <boost/uuid/random_generator.hpp>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <cstddef>
#include <cstring>
#include <exception>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

using namespace std;

// LogicNode 的构造函数原来只有声明没有定义,链接的时候会报 undefined reference,
// 这里补上实现(初始化顺序必须和头文件里成员的声明顺序一致:_recvnode 在前)
LogicNode::LogicNode(shared_ptr<CSession> session, shared_ptr<RecvNode> recvnode)
    : _recvnode(std::move(recvnode)), _session(std::move(session)) {
}

CSession::CSession(boost::asio::io_context &io_context, CServer *server)
    : _socket(io_context), _server(server), _b_close(false),
      _b_head_parse(
          false) { // boost库自带的uuid生成器,就是包含头文件有点麻烦,random_generator()返回的是一个生成器对象,然后再接一个括号是调用伪函数
    boost::uuids::uuid a_uuid = boost::uuids::random_generator()();
    _uuid = boost::uuids::to_string(a_uuid);
    // 包头只需要长度,不需要 msg_id,所以用基类 MsgNode 就够了
    // (原来写 make_shared<RecvNode>(HEAD_TOTAL_LEN) 少传了一个参数,编译不过)
    _recv_head_node = make_shared<MsgNode>(HEAD_TOTAL_LEN);
}

CSession::~CSession() {
    std::cout << "会话已被销毁" << std::endl;
}

tcp::socket &CSession::GetSocket() {
    return _socket;
}

std::string &CSession::GetUuid() {
    return _uuid;
}

void CSession::Start() {
    // 当会话连接后,作为服务器端,是要提供服务的,所以肯定首先需要接收对端发送来的信息,首先启动一个读监听
    memset(_data, 0, MAX_LENGTH);
    _socket.async_read_some(boost::asio::buffer(_data, MAX_LENGTH),
                            std::bind(&CSession::HandleRead, this,
                                      std::placeholders::_1,
                                      std::placeholders::_2, SharedSelf()));
}

void CSession::Send(std::string &msg, short msgid) {
    // 上个锁,避免发送队列被并发读写
    std::lock_guard<std::mutex> lock(_send_lock);
    if (_send_que.size() >= static_cast<size_t>(MAX_SENDQUE)) {
        std::cout << "队列ID : " << _uuid
                  << " 当前消息发送队列已满,队列上限为 : " << MAX_SENDQUE
                  << std::endl;
        return;
    }
    // 入队,等待发送
    _send_que.push(make_shared<SendNode>(
        msg.c_str(), static_cast<short>(msg.size()), msgid));
    // 如果队列里还有别的消息正在发,那它发完自然会接着发,直接返回
    if (_send_que.size() > 1) {
        return;
    }
    // 如果没有,那就启动一个发送
    // 值得注意的是我们自定义的回调读函数和写函数,两者参数数量不同,本质是因为内部实现所用的函数种类有差别
    auto &msgnode = _send_que.front();
    boost::asio::async_write(
        _socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
        std::bind(&CSession::HandleWrite, this, std::placeholders::_1,
                  SharedSelf()));
}

// 重载Send函数,本质原理没区别,就是传入的数据变成了C风格的字符串
void CSession::Send(char *msg, short max_length, short msgid) {
    std::lock_guard<std::mutex> lock(_send_lock);
    if (_send_que.size() >= static_cast<size_t>(MAX_SENDQUE)) {
        std::cout << "队列ID : " << _uuid
                  << " 当前消息发送队列已满,队列上限为 : " << MAX_SENDQUE
                  << std::endl;
        return;
    }

    _send_que.push(make_shared<SendNode>(msg, max_length, msgid));
    if (_send_que.size() > 1) {
        return;
    }
    auto &msgnode = _send_que.front();
    boost::asio::async_write(
        _socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
        std::bind(&CSession::HandleWrite, this, std::placeholders::_1,
                  SharedSelf()));
}

void CSession::Close() {
    if (_b_close) {
        return;
    }
    _b_close = true;
    boost::system::error_code ec;
    // 用带 error_code 的重载,避免 close 抛异常
    _socket.close(ec);
}

// 获取this指针,为什么要用这个方法,是为了避免多次释放
std::shared_ptr<CSession> CSession::SharedSelf() {
    return shared_from_this();
}

// 写回调相比于读回调要简单得多
// 第一个参数是asio库所规定的,后一个是为了做一个伪闭包,增加this引用,防止重复释放导致内存泄露
void CSession::HandleWrite(const boost::system::error_code &error,
                           std::shared_ptr<CSession> shared_self) {
    // pop 队列也要加锁,否则会和 Send 里的 push 竞争
    std::lock_guard<std::mutex> lock(_send_lock);
    try {
        if (!error) {
            if (!_send_que.empty()) {
                _send_que.pop();
            }
            if (!_send_que.empty()) {
                auto &msgnode = _send_que.front();
                boost::asio::async_write(
                    _socket,
                    boost::asio::buffer(msgnode->_data, msgnode->_total_len),
                    std::bind(&CSession::HandleWrite, this,
                              std::placeholders::_1, shared_self));
            }
        } else {
            std::cout << "出了点错误,错误信息 : " << error.message()
                      << std::endl;
            Close();
            _server->ClearSession(_uuid);
        }
    } catch (std::exception &e) {
        std::cout << "出了点错误,错误信息 : " << e.what() << std::endl;
    }
}

// 这是这个服务里里面算是最难的一个函数了
// 用了分次读取的策略,为了数据能被高效的处理:先把包头收全,再按 length 收包体,
// 一个包里可能粘着多条消息,所以用 while 循环把这一批数据全部消费完
void CSession::HandleRead(const boost::system::error_code &error,
                          size_t bytes_transferred,
                          std::shared_ptr<CSession> shared_self) {
    if (error) {
        std::cout << "出了一点错误,错误信息 : " << error.message() << std::endl;
        Close();
        _server->ClearSession(_uuid);
        return;
    }

    try {
        size_t copy_len = 0;
        while (bytes_transferred > 0) {
            if (!_b_head_parse) {
                // ---------- 第一步:收包头(2字节ID + 2字节长度) ----------
                size_t head_need =
                    HEAD_TOTAL_LEN - static_cast<size_t>(_recv_head_node->_cur_len);
                size_t head_take = std::min(head_need, bytes_transferred);
                memcpy(_recv_head_node->_data + _recv_head_node->_cur_len,
                       _data + copy_len, head_take);
                _recv_head_node->_cur_len += static_cast<short>(head_take);
                copy_len += head_take;
                bytes_transferred -= head_take;

                // 头还没收全,保留已收到的部分,等下一次读
                if (_recv_head_node->_cur_len < HEAD_TOTAL_LEN) {
                    break;
                }

                // ---------- 第二步:解析包头 ----------
                unsigned short msg_id = 0;
                memcpy(&msg_id, _recv_head_node->_data, HEAD_ID_LEN);
                // 网络字节序转为本地字节序
                msg_id =
                    boost::asio::detail::socket_ops::network_to_host_short(
                        msg_id);

                short msg_len = 0;
                memcpy(&msg_len, _recv_head_node->_data + HEAD_ID_LEN,
                       HEAD_DATA_LEN);
                msg_len =
                    boost::asio::detail::socket_ops::network_to_host_short(
                        msg_len);

                std::cout << "接收到的ID为 : " << msg_id
                          << " , 数据长度为 : " << msg_len << std::endl;

                // 原来的判断是 msg_id > MAX_LENGTH,拿消息ID和最大长度比没有意义,
                // 真正需要校验的是包体长度
                if (msg_len < 0 || msg_len > MAX_LENGTH) {
                    std::cout << "数据长度不合法 ,当前长度为 : " << msg_len
                              << std::endl;
                    Close();
                    _server->ClearSession(_uuid);
                    return;
                }

                _recv_msg_node =
                    make_shared<RecvNode>(msg_len, static_cast<short>(msg_id));
                _recv_head_node->Clear();
                _b_head_parse = true;
                continue;
            }

            // ---------- 第三步:收包体 ----------
            size_t body_need =
                _recv_msg_node->_total_len - _recv_msg_node->_cur_len;
            size_t body_take = std::min(body_need, bytes_transferred);
            memcpy(_recv_msg_node->_data + _recv_msg_node->_cur_len,
                   _data + copy_len, body_take);
            _recv_msg_node->_cur_len += static_cast<short>(body_take);
            copy_len += body_take;
            bytes_transferred -= body_take;

            // 包体还没收全,等下一次读
            if (_recv_msg_node->_cur_len < _recv_msg_node->_total_len) {
                break;
            }

            _recv_msg_node->_data[_recv_msg_node->_total_len] = '\0';
            std::cout << "接收到的数据为 : " << _recv_msg_node->_data
                      << std::endl;
            // 投递进入逻辑队列
            LogicSystem::GetInstance()->PostMsgToQue(
                make_shared<LogicNode>(shared_from_this(), _recv_msg_node));

            _recv_msg_node.reset();
            _b_head_parse = false;
        }

        // 这一批数据处理完了(或者还没收全),继续挂下一次读
        memset(_data, 0, MAX_LENGTH);
        _socket.async_read_some(boost::asio::buffer(_data, MAX_LENGTH),
                                std::bind(&CSession::HandleRead, this,
                                          std::placeholders::_1,
                                          std::placeholders::_2, shared_self));
    } catch (std::exception &e) {
        cout << "出了一点错误,错误信息 : " << e.what() << std::endl;
    }
}
