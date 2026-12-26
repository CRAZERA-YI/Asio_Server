#include "../include/CServer.h"
#include <functional>
#include <iostream>
#include <memory>
#include <utility>

CServer::CServer(boost::asio::io_context &io_context, short port)
    : _io_context(io_context), _port(port),
      _acceptor(io_context, tcp::endpoint(tcp::v4(), port)) {
    // 其实在这个对象初始化_acceptor的时候,就已经开始监听对应ip是否有消息请求了
    std::cout << "服务器初始化成功,开始监听端口 : " << _port << std::endl;
    // 进入这个函数,开始处理连入的socket
    StartAccept();
}

void CServer::HandleAccept(std::shared_ptr<CSession> new_session,
                           const boost::system::error_code &error) {
    if (!error) {
        // 先记进 _sessions 再 Start,防止 Start 后立刻报错触发 ClearSession 导致关掉的连接反被插回 map
        _sessions.insert(std::make_pair(new_session->GetUuid(), new_session));
        // 开始数据通讯
        new_session->Start();

    } else {
        std::cout << "出了点问题 , 错误信息 : " << error.message() << std::endl;
    }
    // 处理完当前的,继续等待下一个连入
    StartAccept();
}

void CServer::StartAccept() {
    std::shared_ptr<CSession> new_session =
        std::make_shared<CSession>(_io_context, this);
    // 调用acceptor的回调。注意 std::bind 绑定成员函数时,第一个参数必须是对象
    // (this),第二个才是形参,原来写反了会编译报错
    _acceptor.async_accept(
        new_session->GetSocket(),
        std::bind(&CServer::HandleAccept, this, new_session,
                  std::placeholders::_1));
}

void CServer::ClearSession(std::string uuid) {
    _sessions.erase(uuid);
}
