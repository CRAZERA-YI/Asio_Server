#ifndef SERVER_SINGLETON_H
#define SERVER_SINGLETON_H
#include <iostream>
#include <memory>
#include <mutex>

using namespace std;
template <typename T> class Singleton {
  protected:
    // 拷贝构造全部删除,防止外部获取第二个单例
    // 至于为什么单例模式不把构造函数设为私有,这是因为,这个类需要作为父类
    // 要是设为私有了,子类没法继承了
    Singleton() = default;
    Singleton(const Singleton<T> &) = delete;
    Singleton &operator=(const Singleton<T> &st) = delete;
    // 唯一单例
    static std::shared_ptr<T> _instance;

  public:
    static std::shared_ptr<T> GetInstance() {
        static std::once_flag s_flag;
        // 这个lambda表达式只执行一次,而且保证了线程安全
        // 注意:不能用 make_shared<T>(new T),make_shared 是把参数转给 T 的构造函数,
        // 传 T* 进去等于在找 T::T(T*)。而且子类构造函数是私有的,
        // 只能由本类(友元)用 new 来构造
        std::call_once(s_flag, []() { _instance = std::shared_ptr<T>(new T); });
        return _instance;
    }

    void PrintAddress() {
        std::cout << "当前单例的地址为 : " << _instance.get() << std::endl;
    }

    virtual ~Singleton() {
        std::cout << "当前单例已被销毁" << std::endl;
    }
};
// 类内static变量只能在类外定义
template <typename T> std::shared_ptr<T> Singleton<T>::_instance = nullptr;
#endif
