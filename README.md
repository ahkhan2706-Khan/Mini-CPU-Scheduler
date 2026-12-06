MINI CPU SCHEDULER - Operating Systems Lab Project
==================================================



GROUP MEMBERS
-------------
  Name: Abdul Raffay Roll No: 24i2008  (group leader)
  Name: Abdul Hannan Khan  Roll No: 24i2014
  Name: Hamza Adil  Roll No: 24i2130


FILES
-----
  src/scheduler.c   main program: job table, algorithms, dispatcher, threads,
                    logger/report process creation
  src/logger.c      logger program (reads events from stdin = pipe)
  src/report.c      report program (reads metrics from shared memory)
  src/common.h      structs shared by scheduler and report (shared memory layout)
  inputs/jobs1.txt  example from the brief (3 jobs)
  inputs/jobs2.txt  all jobs arrive at time 0
  inputs/jobs3.txt  idle gaps (ready queue empty while jobs are still to come)
  inputs/jobs4.txt  10 unsorted jobs, algorithms give very different results
  results.txt       comparison table (all mode, quantum 2) for every input


HOW TO COMPILE AND RUN
----------------------
  make                              builds scheduler, logger and report
  ./scheduler inputs/jobs1.txt fcfs
  ./scheduler inputs/jobs1.txt sjf
  ./scheduler inputs/jobs1.txt srtf
  ./scheduler inputs/jobs1.txt rr 2
  ./scheduler inputs/jobs1.txt all 2
  make results                      regenerates results.txt
  make clean                        removes binaries and schedule.log

  Quantum is optional; default is 2.
  The events of every run are appended to schedule.log (in the current folder).
  logger and report must be in the same folder as scheduler (make does this).
  One time unit = 200 ms (UNIT_MS in scheduler.c).


HOW IT WORKS (short)
--------------------
  Main thread = dispatcher. It simulates time in steps of one unit.
  For every time unit it:
    1. checks preemption (SRTF: shorter job waiting?  RR: quantum used up?)
    2. if the CPU is free, picks a job from the ready queue (by algorithm)
    3. counts a context switch if the CPU goes from one job to another job
    4. sem_post(run[job]) and then sem_wait(done)  -> the job thread runs 1 unit
       (or the CPU is IDLE for one unit if nothing is ready)
    5. now++ ; if the job's remaining time is 0 it is finished
    6. wakes the arrival thread so it adds jobs arriving at the new time
  Job thread i: loop { sem_wait(run[i]); print; usleep(unit); remaining--;
                       sem_post(done); } until remaining == 0.


SYNCHRONISATION TOOLS
---------------------
  Mutex
    lock (pthread_mutex_t, scheduler.c) protects ALL shared data of a run:
      ready queue (ready_q, q_len), current time (now), job table fields
      (remaining, first_start, completion), released counter, Gantt log,
      writes to the logger pipe, and printf from different threads.

  POSIX unnamed semaphores inside the scheduler process (all initial value 0):
    run_sem[i]  dispatcher -> job thread i : "you have the CPU for one unit"
    done_sem    job thread -> dispatcher   : "my unit is finished"
    tick_sem    dispatcher -> arrival thread : "a new time unit started"
    arr_sem     arrival thread -> dispatcher : "arrivals for this time are queued"

  Process-shared semaphore (in shared memory, pshared = 1, initial value 0):
    SharedReport.ready : scheduler posts it after writing all metrics;
                         report process waits on it before reading.

  No busy waiting: every wait is sem_wait / mutex. usleep is only used to
  simulate one unit of work (or one unit of idle CPU).


PROCESSES AND IPC
-----------------
  Logger : pipe() -> fork(). Child closes the write end, dup2(read end, 0),
           then exec("logger"). Logger reads stdin until EOF and appends to
           schedule.log. Parent closes the read end and writes events.
           At the end the parent closes the write end (logger gets EOF) and
           waitpid()s it -> no zombie.
  Report : SHARED MEMORY = POSIX (shm_open + ftruncate + mmap), name
           "/sched_report_<pid>". Parent creates it, initialises the semaphore,
           fork() + exec("report <name>"). Report attaches and blocks on the
           semaphore. Parent writes the metrics and posts. Parent waitpid()s,
           then sem_destroy + munmap + shm_unlink.


CONVENTIONS / ASSUMPTIONS
-------------------------
  - Ties: earlier arrival first, then smaller job id. Ids are compared so
    that P2 < P10 (shorter id first, then alphabetical).
  - RR: a job arriving at the same moment a quantum expires enters the queue
    BEFORE the preempted job. If the queue is empty when the quantum expires,
    the job just continues (no switch).
  - SRTF: checked at every time unit; equal remaining time -> running job continues.
  - Context switch: job -> different job. First dispatch, and switches to or
    from IDLE, are not counted (so P1 -> IDLE -> P2 counts 0).
  - Input: "id arrival burst" per line, # = comment, blank lines ignored.
    arrival >= 0, burst > 0, ids unique, max 64 jobs, max 15 chars per id.
    The file does not need to be sorted.

KNOWN LIMITATIONS
-----------------
  - Max 64 jobs and a schedule of max 10000 time units.
  - Gantt chart columns are aligned for ids up to 4 characters.
  - Must be run on Linux (uses POSIX shm, unnamed process-shared semaphores).
