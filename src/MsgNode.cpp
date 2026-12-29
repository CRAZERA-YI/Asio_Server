#include "../include/MsgNode.h"
// 换成 Boost 官方公开的 endian 库做字节序转换,不再去引 asio 的内部私有头文件
#include <boost/endian/conversion.hpp>
#include <cstring>

// 接收不用附加额外的信息,所以不用添加
RecvNode::RecvNode(uint16_t max_len, uint16_t msg_id)
    : MsgNode(max_len), _msg_id(msg_id) {
}

// 先转成 uint32_t 再加 HEAD_TOTAL_LEN,避免 16 位无符号加法回绕
SendNode::SendNode(const char *msg, uint16_t max_len, uint16_t msg_id)
    : MsgNode(static_cast<uint32_t>(max_len) + HEAD_TOTAL_LEN),
      _msg_id(msg_id) {
    // 直接按网络字节序(大端)把 2 字节 ID 和 2 字节长度写进缓冲区,跨平台也不会有大小端问题
    auto *raw = reinterpret_cast<unsigned char *>(_data);
    boost::endian::store_big_u16(raw, msg_id);
    boost::endian::store_big_u16(raw + HEAD_ID_LEN, max_len);
    // 附加要发送的数据
    memcpy(_data + HEAD_TOTAL_LEN, msg, max_len);
}
