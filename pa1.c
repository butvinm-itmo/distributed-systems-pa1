#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "pa1.h"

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
    return 0;
}
