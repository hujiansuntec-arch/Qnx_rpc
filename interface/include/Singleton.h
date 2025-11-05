
#pragma once

#include <new>

#define BASEASSERT(cond, fmt, arg...)//if(!(cond)) {BASELOGE(fmt, ##arg);}

#define DECLARE_SINGLETON(CLASS_NAME) \
static void create() \
{ \
    Singleton<CLASS_NAME>::create(); \
}\
\
static void destroy()\
{\
    Singleton<CLASS_NAME>::destroy(); \
}\
static CLASS_NAME& instance()\
{\
    return Singleton<CLASS_NAME>::inst();\
}\
static bool isNull()\
{\
    return Singleton<CLASS_NAME>::isNull();\
}

namespace polaris {
namespace rpc {
template <typename Type>
class Singleton {
public:
    static Type& inst() {
        BASEASSERT(NULL != instance, "%s Singleton::inst call create first", __PRETTY_FUNCTION__);

        return *instance;
    }

    // dangous, please call create first.
    static Type* get() {
        if (NULL == instance) {
            create();
        }

        return instance;
    }

    static bool isNull() {
        return NULL == instance;
    }

    static void create() {
        BASEASSERT(NULL == instance, "%s Singleton::create may has been called", __PRETTY_FUNCTION__);

        instance = new ((void *)buffer) Type;

        BASEASSERT(NULL != instance, "%s Singleton::create operator new fail", __PRETTY_FUNCTION__);
    }

    template<typename T1>
    static void create(T1* t1) {
        BASEASSERT(NULL == instance, "%s Singleton::create may has been called", __PRETTY_FUNCTION__);

        instance = new ((void *)buffer) Type(t1);

        BASEASSERT(NULL != instance, "%s Singleton::create operator new fail", __PRETTY_FUNCTION__);
    }

    template<typename T1>
    static void create(const T1& t1) {
        BASEASSERT(NULL == instance, "%s Singleton::create may has been called", __PRETTY_FUNCTION__);

        instance = new ((void *)buffer) Type(t1);

        BASEASSERT(NULL != instance, "%s Singleton::create operator new fail", __PRETTY_FUNCTION__);
    }

    template<typename T1>
    static void create(T1& t1) {
        BASEASSERT(NULL == instance, "%s Singleton::create may has been called", __PRETTY_FUNCTION__);

        instance = new ((void *)buffer) Type(t1);

        BASEASSERT(NULL != instance, "%s Singleton::create operator new fail", __PRETTY_FUNCTION__);
    }

    static void destroy() {
        if (NULL != instance) {
            instance->~Type();
            instance = NULL;
        }
    }

private:
    Singleton() {}
    static Type* instance;
    static char buffer[sizeof(Type)] __attribute__((aligned(8)));
};

template<typename Type> Type* Singleton<Type>::instance = NULL;
template<typename Type> char Singleton<Type>::buffer[sizeof(Type)] = {0};

template <typename Type>
class WeakSingleton {
public:
    static Type& inst() {
        BASEASSERT(NULL != instance, "%s WeakSingleton::inst must construct first", __PRETTY_FUNCTION__);

        return *instance;
    }

protected:
    WeakSingleton() {
        BASEASSERT(NULL == instance, "%s WeakSingleton::WeakSingleton already constructed", __PRETTY_FUNCTION__);

        instance = (Type*)this;
    }

    ~WeakSingleton() {
        BASEASSERT(NULL != instance, "%s WeakSingleton::~WeakSingleton may double free", __PRETTY_FUNCTION__);

        instance = NULL;
    }

private:
    static Type* instance;
};

template<typename Type> Type* WeakSingleton<Type>::instance = NULL;
}
}
