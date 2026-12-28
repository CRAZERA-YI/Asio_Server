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
#include <string>
#include <utility>

using namespace std;

// LogicNode 的构造函数原来只有声明没有定义,链接的时候会报 undefined reference,
// 这里补上实现(初始化顺序必须和头文件里成员的声明顺序一致:_recvnode 在前)
LogicNode::LogicNode(shared_ptr<CSession> session,
                     shared_ptr<RecvNode> recvnode)
    : _recvnode(std::move(recvnode)), _session(std::move(session)) {
}

CSession::CSession(boost::asio::io_context &io_context, CServer *server)
    : _socket(io_context), _strand(boost::asio::make_strand(io_context)),
      _server(server), _b_close(false),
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

bool CSession::IsClosed() const {
    return _b_close.load(std::memory_order_acquire);
}

void CSession::Start() {
    // 投递到 _strand 里启动首次读,这样就算以后换成多 io_context
    // 线程池、从别的线程调 Start 也是安全的
    auto self = SharedSelf();
    boost::asio::post(_strand, [this, self]() { DoRead(); });
}

void CSession::DoRead() {
    if (_b_close.load(std::memory_order_relaxed)) {
        return;
    }
    // 当会话连接后,作为服务器端,是要提供服务的,所以肯定首先需要接收对端发送来的信息
    memset(_data, 0, MAX_LENGTH);
    // 回调绑到 _strand 上,保证 HandleRead 和 Send/Close 永远不会并发碰同一个
    // _socket
    _socket.async_read_some(
        boost::asio::buffer(_data, MAX_LENGTH),
        boost::asio::bind_executor(
            _strand,
            std::bind(&CSession::HandleRead, this, std::placeholders::_1,
                      std::placeholders::_2, SharedSelf())));
}

void CSession::Send(const std::string &msg, uint16_t msgid) {
    Send(msg.data(), msg.size(), msgid);
}

// 统一发送入口:先拦住空指针、0 字节和超长包,再在调用线程封包后 post 到 _strand 里排队发
void CSession::Send(const char *msg, std::size_t max_length, uint16_t msgid) {
    if (_b_close.load(std::memory_order_acquire)) {
        return;
    }
    if (msg == nullptr || max_length == 0 || max_length > MAX_LENGTH) {
        std::cout << "发送数据长度不合法,当前长度为 : " << max_length
                  << std::endl;
        return;
    }
    auto msg_node =
        make_shared<SendNode>(msg, static_cast<uint16_t>(max_length), msgid);
    auto self = SharedSelf();
    boost::asio::post(_strand, [this, self, msg_node]() { DoSend(msg_node); });
}

void CSession::DoSend(std::shared_ptr<SendNode> msg_node) {
    // 进到 _strand 再看一眼,万一在 post
    // 排队期间连接刚被关了,直接丢掉别再往关掉的 socket 上写
    if (_b_close.load(std::memory_order_relaxed)) {
        return;
    }
    if (_send_que.size() >= static_cast<size_t>(MAX_SENDQUE)) {
        std::cout << "队列ID : " << _uuid
                  << " 当前消息发送队列已满,队列上限为 : " << MAX_SENDQUE
                  << std::endl;
        return;
    }
    // 入队,等待发送(整个 DoSend/DoWrite/HandleWrite 都在 _strand
    // 里,所以不需要额外的 _send_lock)
    _send_que.push(std::move(msg_node));
    // 如果队列里还有别的消息正在发,那它发完自然会接着发,直接返回
    if (_send_que.size() > 1) {
        return;
    }
    DoWrite();
}

void CSession::DoWrite() {
    if (_b_close.load(std::memory_order_relaxed) || _send_que.empty()) {
        return;
    }
    // 值得注意的是我们自定义的回调读函数和写函数,两者参数数量不同,本质是因为内部实现所用的函数种类有差别
    auto &msgnode = _send_que.front();
    boost::asio::async_write(
        _socket, boost::asio::buffer(msgnode->_data, msgnode->_total_len),
        boost::asio::bind_executor(
            _strand, std::bind(&CSession::HandleWrite, this,
                               std::placeholders::_1, SharedSelf())));
}

void CSession::Close() {
    // 关闭也统一丢进 _strand 里做,防止外部线程直接 _socket.close()
    // 把正在跑的读写搞崩
    auto self = SharedSelf();
    boost::asio::post(_strand, [this, self]() { DoClose(); });
}

void CSession::DoClose() {
    // 用 exchange 保证只关一次,就算读写回调同时报错进来也不会重复 Close 或重复
    // ClearSession
    if (_b_close.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    boost::system::error_code ec;
    // 用带 error_code 的重载,避免 shutdown/close 抛异常
    _socket.shutdown(tcp::socket::shutdown_both, ec);
    _socket.close(ec);
    // 顺手把没发出去的队列清掉,早点释放内存
    std::queue<shared_ptr<SendNode>> empty_que;
    _send_que.swap(empty_que);
    if (_server != nullptr) {
        _server->ClearSession(_uuid);
    }
}

// 获取this指针,为什么要用这个方法,是为了避免多次释放
std::shared_ptr<CSession> CSession::SharedSelf() {
    return shared_from_this();
}

// 写回调相比于读回调要简单得多
// 第一个参数是asio库所规定的,后一个是为了做一个伪闭包,增加this引用,防止重复释放导致内存泄露
void CSession::HandleWrite(const boost::system::error_code &error,
                           std::shared_ptr<CSession> shared_self) {
    (void)shared_self;
    try {
        if (!error) {
            if (_b_close.load(std::memory_order_relaxed)) {
                return;
            }
            if (!_send_que.empty()) {
                _send_que.pop();
            }
            if (!_send_que.empty()) {
                DoWrite();
            }
        } else {
            // 连接已经被主动关闭时,挂起的写操作会返回
            // operation_aborted,不算额外错误
            if (!_b_close.load(std::memory_order_relaxed)) {
                std::cout << "出了点错误,错误信息 : " << error.message()
                          << std::endl;
            }
            DoClose();
        }
    } catch (std::exception &e) {
        std::cout << "出了点错误,错误信息 : " << e.what() << std::endl;
        DoClose();
    }
}

// 这是这个服务里里面算是最难的一个函数了
// 用了分次读取的策略,为了数据能被高效的处理:先把包头收全,再按 length 收包体,
// 一个包里可能粘着多条消息,所以用 while 循环把这一批数据全部消费完
void CSession::HandleRead(const boost::system::error_code &error,
                          size_t bytes_transferred,
                          std::shared_ptr<CSession> shared_self) {
    (void)shared_self;
    if (error) {
        if (!_b_close.load(std::memory_order_relaxed)) {
            std::cout << "出了一点错误,错误信息 : " << error.message()
                      << std::endl;
        }
        DoClose();
        return;
    }

    try {
        size_t copy_len = 0;
        while (bytes_transferred > 0) {
            if (!_b_head_parse) {
                // ---------- 第一步:收包头(2字节ID + 2字节长度) ----------
                size_t head_need =
                    HEAD_TOTAL_LEN -
                    static_cast<size_t>(_recv_head_node->_cur_len);
                size_t head_take = std::min(head_need, bytes_transferred);
                memcpy(_recv_head_node->_data + _recv_head_node->_cur_len,
                       _data + copy_len, head_take);
                _recv_head_node->_cur_len += static_cast<uint32_t>(head_take);
                copy_len += head_take;
                bytes_transferred -= head_take;

                // 头还没收全,保留已收到的部分,等下一次读
                if (_recv_head_node->_cur_len < HEAD_TOTAL_LEN) {
                    break;
                }

                // ---------- 第二步:解析包头 ----------
                // 协议里 2 字节 ID 和 2 字节长度都用无符号 uint16_t,避免大于 32767 时变成负数
                uint16_t msg_id = 0;
                memcpy(&msg_id, _recv_head_node->_data, HEAD_ID_LEN);
                // 网络字节序转为本地字节序
                msg_id = boost::asio::detail::socket_ops::network_to_host_short(
                    msg_id);

                uint16_t msg_len = 0;
                memcpy(&msg_len, _recv_head_node->_data + HEAD_ID_LEN,
                       HEAD_DATA_LEN);
                msg_len =
                    boost::asio::detail::socket_ops::network_to_host_short(
                        msg_len);

                std::cout << "接收到的ID为 : " << msg_id
                          << " , 数据长度为 : " << msg_len << std::endl;

                // 0 字节空包和超过 MAX_LENGTH 的超长包都直接拦掉关连接,
                // 防止空包卡死状态机或者恶意超长包打爆内存
                if (msg_len == 0 || msg_len > MAX_LENGTH) {
                    std::cout << "数据长度不合法 ,当前长度为 : " << msg_len
                              << std::endl;
                    DoClose();
                    return;
                }

                _recv_msg_node = make_shared<RecvNode>(msg_len, msg_id);
                _recv_head_node->Clear();
                _b_head_parse = true;
                continue;
            }

            // ---------- 第三步:收包体 ----------
            size_t body_need = static_cast<size_t>(_recv_msg_node->_total_len -
                                                   _recv_msg_node->_cur_len);
            size_t body_take = std::min(body_need, bytes_transferred);
            memcpy(_recv_msg_node->_data + _recv_msg_node->_cur_len,
                   _data + copy_len, body_take);
            _recv_msg_node->_cur_len += static_cast<uint32_t>(body_take);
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
        DoRead();
    } catch (std::exception &e) {
        cout << "出了一点错误,错误信息 : " << e.what() << std::endl;
        DoClose();
    }
}
