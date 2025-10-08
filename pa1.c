#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "common.h"
#include "ipc.h"
#include "pa1.h"
#include "worker.h"

#define defer_return(r) \
    do {                \
        result = r;     \
        goto defer;     \
    } while (0)

int run_worker(Worker* self) {
    fprintf(self->events_log, log_started_fmt, self->id, getpid(), getppid());

    Message msg = (Message) { .s_header = { .s_magic = MESSAGE_MAGIC, .s_payload_len = 0, .s_type = STARTED, .s_local_time = 0 } };
    if (send_multicast(self, &msg) != 0) {
        fprintf(self->events_log, "Process %1d failed to multicast STARTED message\n", self->id);
        return 1;
    }

    fprintf(self->events_log, log_done_fmt, self->id);
    return 0;
}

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

    FILE* pipes_log_fd = fopen(pipes_log, "w");
    if (pipes_log_fd == NULL) {
        fprintf(stderr, "Failed to open file %s: %s", pipes_log, strerror(errno));
        return 1;
    }

    FILE* events_log_fd = fopen(events_log, "w");
    if (events_log_fd == NULL) {
        fprintf(stderr, "Failed to open file %s: %s", events_log, strerror(errno));
        return 1;
    }

    workers = calloc(workers_count + 1, sizeof(Worker));
    if (init_workers(workers, workers_count, events_log_fd, pipes_log_fd) != 0) defer_return(1);

    for (worker_id self_id = PARENT_ID + 1; self_id < workers_count + 1; self_id++) {
        switch (fork()) {
        case -1: {
            fprintf(stderr, "Failed to fork a new process for worker %d: %s\n", self_id, strerror(errno));
            defer_return(2);
        } break;
        case 0: {
            exit(run_worker(&workers[self_id]));
        } break;
        default: {
        } break;
        }
    }

defer:
    if (workers != NULL) {
        for (local_id self_id = 0; self_id < workers_count + 1; self_id++) deinit_worker(&workers[self_id], pipes_log_fd);
        free(workers);
    }
    fclose(pipes_log_fd);
    fclose(events_log_fd);
    return result;
}
