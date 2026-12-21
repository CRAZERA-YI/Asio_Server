#include "include/CServer.h"
#include <boost/asio.hpp>
#include <csignal>
#include <iostream>

using namespace std;

int main() {
    try {
        boost::asio::io_context io_context;
        // 注册信号,SIGINT和SIGTERM都是中断信号,SIGINT可以由Ctrl+C实现
        boost::asio::signal_set signals(io_context, SIGINT, SIGTERM);
        // 捕获信号,捕获到了那就停止ioc循环,关闭服务器
        // 注意:这里不能写成 [](auto, auto),泛型 lambda 是 C++14 才有的
        signals.async_wait([&io_context](const boost::system::error_code &,
                                        int) { io_context.stop(); });
        CServer s(io_context, 10086);
        io_context.run();
    } catch (std::exception &e) {
        std::cerr << "出了点问题 : " << e.what() << endl;
    }
    return 0;
}
