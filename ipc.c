#include "ipc.h"
#include "worker.h"
#include <assert.h>
#include <errno.h>
#include <unistd.h>

int send(void* self, local_id dst, const Message* msg) {
    Worker* s = self;
    assert((s->id != dst) && "Send to self");

    size_t msg_size = sizeof(msg->s_header) + msg->s_header.s_payload_len;
    size_t sent_total = 0;
    while (sent_total < msg_size) {
        ssize_t sent = write(s->chs[dst].write_fd, (const char*)msg + sent_total, msg_size - sent_total);
        if (sent > 0) {
            sent_total += sent;
        } else if (sent == 0) {
            return -1;
        } else {
            if (errno != EAGAIN && errno != EINTR) {
                return -1;
            }
            continue;
        }
    }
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
