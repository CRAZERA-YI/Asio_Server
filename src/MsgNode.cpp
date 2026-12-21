#include "../include/MsgNode.h"
// 只需要用到 socket_ops 里的字节序转换函数,包含声明所在的头文件即可。
// 原来直接 include 的 socket_ops.ipp 是 Boost 内部的实现文件,不能这样用
#include <boost/asio/detail/socket_ops.hpp>
#include <cstring>

// 接收不用附加额外的信息,所以不用添加
RecvNode::RecvNode(short max_len, short msg_id)
    : MsgNode(max_len), _msg_id(msg_id) {
}

//+HEAD_TOTAL_LEN为了扩充四个字的长度来放置消息信息
SendNode::SendNode(const char *msg, short max_len, short msg_id)
    : MsgNode(max_len + HEAD_TOTAL_LEN), _msg_id(msg_id) {
    // 转为网络字节序,防止大小端导致的数据错乱
    short msg_id_host =
        boost::asio::detail::socket_ops::host_to_network_short(msg_id);
    memcpy(_data, &msg_id_host, HEAD_ID_LEN);
    short max_len_host =
        boost::asio::detail::socket_ops::host_to_network_short(max_len);
    memcpy(_data + HEAD_ID_LEN, &max_len_host, HEAD_DATA_LEN);
    // 附加要发送的数据
    memcpy(_data + HEAD_TOTAL_LEN, msg, max_len);
}
