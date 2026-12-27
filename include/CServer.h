#ifndef SERVER_CSERVER_H
#define SERVER_CSERVER_H
#include "CSession.h"
#include <boost/asio.hpp>
#include <cstddef>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

class CServer {
  public:
    CServer(boost::asio::io_context &io_context, short port);
    // 传 const 引用,UUID 有 36 字节超了 SSO,省掉每次断连都拷贝一次字符串
    void ClearSession(const std::string &uuid);
    std::shared_ptr<CSession> FindSession(const std::string &uuid) const;
    std::size_t SessionCount() const;
    void CloseAllSessions();

  private:
    // 获取socket的回调函数
    void HandleAccept(std::shared_ptr<CSession> new_session,
                      const boost::system::error_code &error);
    // 启动器
    void StartAccept();
    boost::asio::io_context &_io_context;
    short _port;
    boost::asio::ip::tcp::acceptor _acceptor;
    // 会话按 UUID 查找不需要排序,换成 unordered_map 后插查删平均都是 O(1)
    std::unordered_map<std::string, std::shared_ptr<CSession>> _sessions;
    // 保护 _sessions 的锁;标成 mutable 是为了在 const 成员函数里也能加锁
    mutable std::mutex _mutex;
};

#endif
