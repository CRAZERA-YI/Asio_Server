#include "../include/MsgNode.h"
// 只需要用到 socket_ops 里的字节序转换函数,包含声明所在的头文件即可。
// 原来直接 include 的 socket_ops.ipp 是 Boost 内部的实现文件,不能这样用
#include <boost/asio/detail/socket_ops.hpp>
#include <cstring>

// 接收不用附加额外的信息,所以不用添加
RecvNode::RecvNode(uint16_t max_len, uint16_t msg_id)
    : MsgNode(max_len), _msg_id(msg_id) {
}

// 先转成 uint32_t 再加 HEAD_TOTAL_LEN,避免 16 位无符号加法回绕
SendNode::SendNode(const char *msg, uint16_t max_len, uint16_t msg_id)
    : MsgNode(static_cast<uint32_t>(max_len) + HEAD_TOTAL_LEN),
      _msg_id(msg_id) {
    // 转为网络字节序,防止大小端导致的数据错乱
    uint16_t msg_id_net =
        boost::asio::detail::socket_ops::host_to_network_short(msg_id);
    memcpy(_data, &msg_id_net, HEAD_ID_LEN);
    uint16_t max_len_net =
        boost::asio::detail::socket_ops::host_to_network_short(max_len);
    memcpy(_data + HEAD_ID_LEN, &max_len_net, HEAD_DATA_LEN);
    // 附加要发送的数据
    memcpy(_data + HEAD_TOTAL_LEN, msg, max_len);
}
