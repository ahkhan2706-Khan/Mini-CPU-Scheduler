/* common.h - definitions shared by scheduler.c and report.c */
#ifndef COMMON_H
#define COMMON_H

#include <semaphore.h>

#define MAX_JOBS   64      /* max jobs in one input file            */
#define MAX_ID     16      /* max length of a job id (incl. '\0')   */
#define MAX_ALGOS  4       /* fcfs, sjf, srtf, rr                   */

/* Final metrics of one job (what the report program prints). */
typedef struct {
    char id[MAX_ID];
    int  arrival, burst, completion, turnaround, waiting, response;
} JobResult;

/* Final metrics of one algorithm run. */
typedef struct {
    char      name[32];          /* e.g. "Round Robin (q = 2)" */
    int       njobs;
    JobResult jobs[MAX_JOBS];
    double    avg_waiting, avg_turnaround, avg_response;
    int       context_switches;
} AlgoResult;

/* Layout of the shared memory segment.
 * 'ready' is a process-shared semaphore (initial value 0). The scheduler
 * posts it after it has finished writing; the report waits on it. */
typedef struct {
    sem_t      ready;
    int        count;            /* how many entries of results[] are used */
    AlgoResult results[MAX_ALGOS];
} SharedReport;

#endif
