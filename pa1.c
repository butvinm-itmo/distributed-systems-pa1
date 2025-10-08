#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ipc.h"

typedef struct {
    int read_fd;
    int write_fd;
} Channel;

typedef struct {
    local_id id;
    Channel* chs;
    size_t nbr_count;
} Worker;

int init_duplex_channel(Channel* ch_0, Channel* ch_1) {
    int fildes[2];

    if (pipe(fildes) == -1) return -1;
    ch_0->read_fd = fildes[0];
    ch_1->write_fd = fildes[1];

    if (pipe(fildes) == -1) return -1;
    ch_1->read_fd = fildes[0];
    ch_0->write_fd = fildes[1];

    return 0;
}

void init_worker(Worker* self, local_id id, size_t nbr_count) {
    self->id = id;
    self->nbr_count = nbr_count;
    self->chs = calloc(nbr_count + 1, sizeof(Channel));
}

int main(int argc, char** argv) {
    if (argc != 3) {
        fprintf(stderr, "usage: %s -p X\n", argv[0]);
        return 1;
    }
    if (strcmp(argv[1], "-p")) {
        fprintf(stderr, "usage: %s -p X\n", argv[0]);
        return 1;
    }
    int x = atoi(argv[2]);
    if (x <= 0) {
        fprintf(stderr, "error: Number of processes must be a positive integer\n");
        return 1;
    }
    int n = x + 1;

    Worker* workers = calloc(n, sizeof(Worker));
    for (local_id self_id = 0; self_id < n; self_id++) init_worker(&workers[self_id], self_id, x);

    for (local_id self_id = 0; self_id < n; self_id++) {
        for (local_id other_id = self_id + 1; other_id < n; other_id++) {
            if (init_duplex_channel(&workers[self_id].chs[other_id], &workers[other_id].chs[self_id]) == -1) {
                fprintf(stderr, "Failed to initialize a duplex channel between [%d] and [%d]: %s\n", self_id, other_id, strerror(errno));
                goto defer;
            }
        }
    }

    Worker root = workers[0];

defer:
    for (local_id self_id = 0; self_id < x; self_id++) free(workers[self_id].chs);
    free(workers);
    return 0;
}
