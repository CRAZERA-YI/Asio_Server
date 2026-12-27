#include "../include/CServer.h"
#include <functional>
#include <iostream>
#include <memory>
#include <utility>
#include <vector>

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
        // 先加锁塞进 _sessions,出大括号放锁后再 Start
        // 既避免锁着 _mutex 去跑 Start,也防止刚 Start 就报错 ClearSession 导致反插
        {
            std::lock_guard<std::mutex> lock(_mutex);
            _sessions.emplace(new_session->GetUuid(), new_session);
        }
        // 开始数据通讯
        new_session->Start();
    } else {
        // acceptor 被主动关掉时直接退,别再接着 StartAccept 了
        if (error == boost::asio::error::operation_aborted) {
            return;
        }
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

void CServer::ClearSession(const std::string &uuid) {
    // 把要删的 shared_ptr 先移到锁外再析构,
    // 万一 _sessions 拿着最后一个引用,也能避免持锁跑 ~CSession()
    std::shared_ptr<CSession> removed;
    {
        std::lock_guard<std::mutex> lock(_mutex);
        auto it = _sessions.find(uuid);
        if (it != _sessions.end()) {
            removed = std::move(it->second);
            _sessions.erase(it);
        }
    }
}

std::shared_ptr<CSession>
CServer::FindSession(const std::string &uuid) const {
    std::lock_guard<std::mutex> lock(_mutex);
    auto it = _sessions.find(uuid);
    if (it == _sessions.end()) {
        return nullptr;
    }
    return it->second;
}

std::size_t CServer::SessionCount() const {
    std::lock_guard<std::mutex> lock(_mutex);
    return _sessions.size();
}

void CServer::CloseAllSessions() {
    // 锁内只做快照拷贝,放锁后再逐个 Close,防止锁里调 Close 回调 ClearSession 引起死锁
    std::vector<std::shared_ptr<CSession>> snapshot;
    {
        std::lock_guard<std::mutex> lock(_mutex);
        snapshot.reserve(_sessions.size());
        for (const auto &kv : _sessions) {
            snapshot.push_back(kv.second);
        }
    }
    for (auto &session : snapshot) {
        session->Close();
    }
}
