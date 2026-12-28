#ifndef SERVER_CSESSION_H
#define SERVER_CSESSION_H
#include "MsgNode.h"
#include "const.h"
#include <atomic>
#include <boost/asio.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/strand.hpp>
#include <boost/system/error_code.hpp>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <queue>
#include <string>

using namespace std;
using boost::asio::ip::tcp;

class LogicSystem;
class CServer;

class CSession : public std::enable_shared_from_this<CSession> {
  public:
    // io_context需要用来初始化socket
    CSession(boost::asio::io_context &io_context, CServer *server);
    ~CSession();
    tcp::socket &GetSocket();
    std::string &GetUuid();
    bool IsClosed() const;
    // 开始通信
    void Start();
    // 两个send函数的重载(任意线程都能安全调用,内部会投递到 _strand 上执行)
    // 长度统一用无符号 size_t / uint16_t,防止大字符串强转有符号 short 截断成负数
    void Send(const char *msg, std::size_t max_length, uint16_t msgid);
    void Send(const std::string &msg, uint16_t msgid);
    // 关闭通信(任意线程都能安全调用)
    void Close();
    // 获取当前的类的this指针
    std::shared_ptr<CSession> SharedSelf();

  private:
    // 下面这些 Do* 和 Handle* 都保证只跑在 _strand 里,相当于天然串行,不用再手写
    // _send_lock
    void DoRead();
    void DoSend(std::shared_ptr<SendNode> msg_node);
    void DoWrite();
    void DoClose();
    // 读和写的回调函数,至于为什么写函数没有用bytes_transferred,这是因为write内部用的async_write一次就可以传输完
    void HandleRead(const boost::system::error_code &error,
                    size_t bytes_transferred, shared_ptr<CSession> shared_self);
    void HandleWrite(const boost::system::error_code &error,
                     std::shared_ptr<CSession> shared_self);
    std::string _uuid;
    tcp::socket _socket;
    // 给每个连接配一个 strand,保证同一个 socket
    // 上的读、写、关闭不会在多线程里撞车
    boost::asio::strand<boost::asio::io_context::executor_type> _strand;
    char _data[MAX_LENGTH];
    CServer *_server;
    // 改成 atomic,这样别的线程调 Send 时能先快速判一下连接关没关
    std::atomic<bool> _b_close;
    std::queue<shared_ptr<SendNode>> _send_que;
    std::shared_ptr<RecvNode> _recv_msg_node;
    bool _b_head_parse;
    std::shared_ptr<MsgNode> _recv_head_node;
};

class LogicNode {
    friend class LogicSystem;

  public:
    LogicNode(shared_ptr<CSession>, shared_ptr<RecvNode>);

  private:
    shared_ptr<RecvNode> _recvnode;
    shared_ptr<CSession> _session;
};
#endif
