#ifndef SERVER_CSESSION_H
#define SERVER_CSESSION_H
#include "MsgNode.h"
#include "const.h"
#include <boost/asio.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/system/error_code.hpp>
#include <cstddef>
#include <memory>
#include <mutex>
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
    // 开始通信
    void Start();
    // 两个send函数的重载
    void Send(char *msg, short max_length, short msgid);
    void Send(std::string &msg, short msgid);
    // 关闭通信
    void Close();
    // 获取当前的类的this指针
    std::shared_ptr<CSession> SharedSelf();

  private:
    // 读和写的回调函数,至于为什么写函数没有用bytes_transferred,这是因为write内部用的async_send函数一次就可以传输完
    void HandleRead(const boost::system::error_code &error,
                    size_t bytes_transferred, shared_ptr<CSession> shared_self);
    void HandleWrite(const boost::system::error_code &error,
                     std::shared_ptr<CSession> shared_self);
    std::string _uuid;
    tcp::socket _socket;
    char _data[MAX_LENGTH];
    CServer *_server;
    bool _b_close;
    std::queue<shared_ptr<SendNode>> _send_que;
    std::mutex _send_lock;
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
