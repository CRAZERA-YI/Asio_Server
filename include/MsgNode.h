#ifndef SERVER_MSGNODE_H
#define SERVER_MSGNODE_H
// 需要用到里面的memset函数
#include <cstring>
// 标准输入输出用于报错
#include <iostream>
// 标定长度规则
#include "const.h"
#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <cstdint>

using namespace std;
using boost::asio::ip::tcp;
class LogicSystem;

// 作为消息类的父类
class MsgNode {
  public:
    // 内部总长和偏移用 uint32_t,防止以后包体接近 65535 时加上 4 字节包头发生 16 位溢出
    explicit MsgNode(uint32_t max_len) : _total_len(max_len), _cur_len(0) {
        _data = new char[_total_len + 1]();
        _data[_total_len] = '\0';
    }

    // 基类析构函数要写成虚函数,否则通过基类指针 delete 派生类对象时析构不完整
    virtual ~MsgNode() {
        cout << "消息体已被销毁" << endl;
        delete[] _data;
    }

    // 禁止拷贝,避免同一块 _data 被 delete 两次
    MsgNode(const MsgNode &) = delete;
    MsgNode &operator=(const MsgNode &) = delete;

    void Clear() {
        memset(_data, 0, _total_len);
        _cur_len = 0;
    }
    uint32_t _total_len;
    uint32_t _cur_len;
    char *_data;
};

class RecvNode : public MsgNode {
    friend class LogicSystem;

  public:
    RecvNode(uint16_t max_len, uint16_t msg_id);

  private:
    uint16_t _msg_id;
};

class SendNode : public MsgNode {
    friend class LogicSystem;

  public:
    SendNode(const char *msg, uint16_t max_len, uint16_t msg_id);

  private:
    uint16_t _msg_id;
};

#endif
