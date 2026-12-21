# Asio_Server

基于 **C++11 + Boost.Asio + JsonCpp** 的异步 TCP 通信服务端（网络层与逻辑层解耦），用于学习和实践 C++ 高并发网络编程。

## 功能特性

- **异步 TCP 服务端**：基于 `boost::asio::io_context` 事件循环处理连接接收与异步读写，默认监听端口 `10086`。
- **网络层与逻辑层解耦**：`CSession` 接收完整数据包后封装为 `LogicNode`，投递至线程安全单例 `LogicSystem`（CRTP + `std::call_once`）的消息队列，由独立逻辑线程通过 `std::mutex` + `std::condition_variable` 消费并按 `msg_id` 分发回调。
- **自定义二进制 TLV 协议**：采用 `2 字节 msg_id + 2 字节 msg_len + 载荷`（4 字节包头），配合 `network_to_host_short` 进行网络字节序转换，分步状态机接收包头与包体，解决 TCP 粘包/半包并校验非法长度。
- **并发发送队列与生命周期安全**：每个连接维护独立发送队列（`_send_que` + `_send_lock` + 队列上限 `MAX_SENDQUE = 1000`），保证异步写操作有序；通过 `std::shared_ptr` + `std::enable_shared_from_this` 延长异步回调中 `CSession` 生命周期，防止悬空指针与二次析构；`MsgNode` 使用虚析构并禁止拷贝防止重复释放。
- **JsonCpp 结构化消息序列化**：使用 `JsonCpp` 解析与封装 JSON 消息体（自动兼容 Linux `<jsoncpp/json/json.h>` 与 vcpkg `<json/json.h>`）。
- **优雅退出（Graceful Shutdown）**：`main.cpp` 使用 `boost::asio::signal_set` 捕获 `SIGINT` / `SIGTERM` 停止 `io_context` 循环；`LogicSystem` 析构时持锁置位停止标志、唤醒工作线程并排空队列后 `join`。

## 目录结构

```text
Asio_Server/
├── CMakeLists.txt
├── main.cpp
├── include/
│   ├── CServer.h        # 监听与会话 map 管理
│   ├── CSession.h       # 异步读写、状态机解包、并发发送队列
│   ├── LogicSystem.h    # 独立逻辑线程、消息队列与回调路由
│   ├── MsgNode.h        # 收发消息节点基类/派生类
│   ├── Singleton.h      # 线程安全单例模板（CRTP + std::call_once）
│   └── const.h          # 协议长度与消息 ID 常量
└── src/
    ├── CServer.cpp
    ├── CSession.cpp
    ├── LogicSystem.cpp
    └── MsgNode.cpp
```

## 环境依赖

- **C++11** 或更高版本
- **CMake** 3.13+
- **Boost**（`system`、`asio`、`uuid`）
- **JsonCpp** + **pkg-config**

### Ubuntu / Debian 安装依赖

```bash
sudo apt update
sudo apt install build-essential cmake pkg-config libboost-all-dev libjsoncpp-dev
```

## 编译与运行

```bash
cmake -S . -B build
cmake --build build -j
./Server
```

编译生成的可执行文件位于项目根目录 `./Server`（默认监听 `0.0.0.0:10086`），按 `Ctrl+C` 可触发信号优雅退出。
