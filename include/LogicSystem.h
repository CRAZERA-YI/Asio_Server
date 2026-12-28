#ifndef SERVER_LOGICSYSTEM_H
#define SERVER_LOGICSYSTEM_H
#include "CSession.h"
#include "MsgNode.h"
#include "Singleton.h"
#include "const.h"
#include <condition_variable>
#include <functional>
// jsoncpp 的头文件路径在不同平台/包管理器下不一样:
// Linux 一般是 <jsoncpp/json/json.h>,Windows(vcpkg)一般是 <json/json.h>
#if defined(__has_include)
#if __has_include(<json/json.h>)
#include <json/json.h>
#elif __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#endif
#else
#include <jsoncpp/json/json.h>
#endif
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <thread>
// 定义一个回调函数类型
using FunCallBack = function<void(shared_ptr<CSession>, uint16_t msg_id,
                                  const string &msg_data)>;

class LogicSystem : public Singleton<LogicSystem> {
    // 单例的 GetInstance 里要 new LogicSystem,必须给它开权限,
    // 原来写的 friend class LogicSystem 是自己交自己,没有作用
    friend class Singleton<LogicSystem>;

  public:
    ~LogicSystem();
    void
    PostMsgToQue(shared_ptr<LogicNode> msg); // 把接收到的信息投入逻辑处理队列
  private:
    LogicSystem();
    void DealMsg();
    void DispatchMsg(const std::shared_ptr<LogicNode> &msg_node);
    void RegisterCallBacks();
    void HelloWordCallBack(shared_ptr<CSession>, uint16_t msg_id,
                           const string &msg_data);
    std::thread _worker_thread;
    std::queue<shared_ptr<LogicNode>> _msg_que;
    std::mutex _mutex;
    std::condition_variable _consume;
    bool _b_stop;
    std::map<uint16_t, FunCallBack> _fun_callbacks;
};

#endif
