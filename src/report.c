/*
 * report.c - the report process.
 *
 *   ./report <shm_name>      (started by the scheduler with fork() + exec())
 *
 * Attaches to the POSIX shared memory segment created by the scheduler,
 * waits on the semaphore inside it until the data is ready, then prints
 * the final report.
 */
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include "common.h"

int main(int argc, char *argv[])
{
    if (argc != 2) { fprintf(stderr, "usage: %s <shm_name>\n", argv[0]); return 1; }

    int fd = shm_open(argv[1], O_RDWR, 0);
    if (fd == -1) { perror("report: shm_open"); return 1; }
    SharedReport *shm = mmap(NULL, sizeof(SharedReport), PROT_READ | PROT_WRITE,
                             MAP_SHARED, fd, 0);
    close(fd);
    if (shm == MAP_FAILED) { perror("report: mmap"); return 1; }

    sem_wait(&shm->ready);          /* block until the scheduler has written everything */

    printf("################ FINAL REPORT (report process, pid %d) ################\n",
           (int)getpid());
    for (int a = 0; a < shm->count; a++) {
        const AlgoResult *r = &shm->results[a];
        printf("\n%s\n", r->name);
        printf("  %-6s %8s %6s %11s %11s %8s %9s\n",
               "Job", "Arrival", "Burst", "Completion", "Turnaround", "Waiting", "Response");
        for (int i = 0; i < r->njobs; i++) {
            const JobResult *j = &r->jobs[i];
            printf("  %-6s %8d %6d %11d %11d %8d %9d\n", j->id, j->arrival, j->burst,
                   j->completion, j->turnaround, j->waiting, j->response);
        }
        printf("  %-6s %8s %6s %11s %11.2f %8.2f %9.2f\n", "Average", "", "", "",
               r->avg_turnaround, r->avg_waiting, r->avg_response);
        printf("  Context switches: %d\n", r->context_switches);
    }
    printf("\n########################################################################\n");

    munmap(shm, sizeof(SharedReport));
    return 0;
}
