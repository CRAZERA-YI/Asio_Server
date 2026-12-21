#ifndef SERVER_CSERVER_H
#define SERVER_CSERVER_H
#include "CSession.h"
#include <boost/asio.hpp>
#include <iostream>
#include <map>
#include <memory>
#include <string>

class CServer {
  public:
    CServer(boost::asio::io_context &io_context, short port);
    // 移除map里面的数字
    void ClearSession(std::string uuid);

  private:
    // 获取socket的回调函数
    void HandleAccept(std::shared_ptr<CSession> new_session,
                      const boost::system::error_code &error);
    // 启动器
    void StartAccept();
    boost::asio::io_context &_io_context;
    short _port;
    boost::asio::ip::tcp::acceptor _acceptor;
    // 这个map用于储存uuid与其对应的CSession的关系,便于管理
    std::map<std::string, std::shared_ptr<CSession>> _sessions;
};

#endif
