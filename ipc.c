#include "ipc.h"
#include "worker.h"

static const char* message_type_name[] = {
    [STARTED] = "STARTED",
    [DONE] = "DONE",
    [ACK] = "ACK",
    [STOP] = "STOP",
    [TRANSFER] = "TRANSFER",
    [BALANCE_HISTORY] = "BALANCE_HISTORY",
    [CS_REQUEST] = "CS_REQUEST",
    [CS_REPLY] = "CS_REPLY",
    [CS_RELEASE] = "CS_RELEASE",
};

int send(void* self, local_id dst, const Message* msg) {
    Worker* s = self;
    printf("send(%d, %d, %s)\n", s->id, dst, message_type_name[msg->s_header.s_type]);
    return 0;
}

int send_multicast(void* self, const Message* msg) {
    Worker* s = self;
    printf("send_multicast(%d, %s)\n", s->id, message_type_name[msg->s_header.s_type]);
    return 0;
}

int receive(void* self, local_id from, Message* msg) {
    Worker* s = self;
    printf("receive(%d, %d)\n", s->id, from);
    return 0;
}

int receive_any(void* self, Message* msg) {
    Worker* s = self;
    printf("receive_any(%d)\n", s->id);
    return 0;
}
