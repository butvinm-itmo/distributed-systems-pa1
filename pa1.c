#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "common.h"
#include "ipc.h"

static FILE* pipes_log_fd;

typedef struct {
    int read_fd;
    int write_fd;
} Channel;

typedef struct {
    local_id id;
    Channel* chs;
    local_id nbr_count;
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

void init_worker(Worker* self, local_id id, local_id nbr_count) {
    self->id = id;
    self->nbr_count = nbr_count;
    self->chs = calloc(nbr_count + 1, sizeof(Channel));
}

void deinit_worker(Worker* self) {
    for (local_id other_id = 0; other_id < self->nbr_count + 1; other_id++) {
        close(self->chs[other_id].read_fd);
        close(self->chs[other_id].write_fd);
        fprintf(pipes_log_fd, "Close semi-duplex channel between processes %d and %d\n", self->id, other_id);
    }
    free(self->chs);
}

int init_workers(Worker* workers, local_id nbr_count) {
    for (local_id self_id = 0; self_id < nbr_count + 1; self_id++) init_worker(&workers[self_id], self_id, nbr_count);

    for (local_id self_id = 0; self_id < nbr_count + 1; self_id++) {
        for (local_id other_id = self_id + 1; other_id < nbr_count + 1; other_id++) {
            if (init_duplex_channel(&workers[self_id].chs[other_id], &workers[other_id].chs[self_id]) != 0) {
                fprintf(stderr, "Failed to initialize a duplex channel between [%d] and [%d]: %s\n", self_id, other_id, strerror(errno));
                return 1;
            }
            fprintf(pipes_log_fd, "Open duplex channel between processes %d and %d\n", self_id, other_id);
        }
    }
    return 0;
}

int send(void* self, local_id dst, const Message* msg);

int send_multicast(void* self, const Message* msg);

int receive(void* self, local_id from, Message* msg);

int receive_any(void* self, Message* msg);

#define defer_return(r) \
    do {                \
        result = r;     \
        goto defer;     \
    } while (0)

int arg_parse(int argc, char** argv) {
    if (argc != 3) {
        fprintf(stderr, "usage: %s -p X\n", argv[0]);
        return -1;
    }
    if (strcmp(argv[1], "-p")) {
        fprintf(stderr, "usage: %s -p X\n", argv[0]);
        return -1;
    }
    int x = atoi(argv[2]);
    if (x <= 0) {
        fprintf(stderr, "error: Number of processes must be a positive integer\n");
        return -1;
    }
    return x;
}

int main(int argc, char** argv) {
    int result = 0;
    Worker* workers = NULL;

    int workers_count = arg_parse(argc, argv);
    if (workers_count <= 0) return 1;

    pipes_log_fd = fopen(pipes_log, "w");
    if (pipes_log_fd == NULL) {
        fprintf(stderr, "Failed to open file %s: %s", pipes_log, strerror(errno));
        return 1;
    }

    workers = calloc(workers_count + 1, sizeof(Worker));
    if (init_workers(workers, workers_count) != 0) defer_return(1);

defer:
    if (workers != NULL) {
        for (local_id self_id = 0; self_id < workers_count + 1; self_id++) deinit_worker(&workers[self_id]);
        free(workers);
    }
    fclose(pipes_log_fd);
    return result;
}
