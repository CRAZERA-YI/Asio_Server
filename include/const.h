#ifndef SERVER_CONST_H
#define SERVER_CONST_H
#include <cstdint>

#define MAX_LENGTH (1024 * 2)
#define HEAD_ID_LEN 2
#define HEAD_DATA_LEN 2
#define HEAD_TOTAL_LEN 4
#define MAX_RECVQUE 1000
#define MAX_SENDQUE 1000

enum : uint16_t { MSG_HELLO_WORLD = 1001 };

#endif
