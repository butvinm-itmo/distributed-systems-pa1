#include "ipc.h"
#include "worker.h"
#include <assert.h>
#include <unistd.h>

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
    assert((s->id != dst) && "Send to self");
    size_t size = sizeof(msg->s_header) + msg->s_header.s_payload_len;
    if (write(s->chs[dst].write_fd, msg, size) != size) return 1;
    return 0;
}

int send_multicast(void* self, const Message* msg) {
    Worker* s = self;
    for (worker_id nbr_id = 0; nbr_id < s->nbr_count + 1; nbr_id++) {
        if (nbr_id == s->id) continue;
        int result = send(self, nbr_id, msg);
        if (result != 0) return result;
    }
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
