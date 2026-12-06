CC     = gcc
CFLAGS = -Wall -Wextra -pthread -O2
LIBS   = -pthread -lrt

all: scheduler logger report

scheduler: src/scheduler.c src/common.h
	$(CC) $(CFLAGS) -o scheduler src/scheduler.c $(LIBS)

logger: src/logger.c
	$(CC) $(CFLAGS) -o logger src/logger.c $(LIBS)

report: src/report.c src/common.h
	$(CC) $(CFLAGS) -o report src/report.c $(LIBS)

# Regenerate results.txt (comparison table of 'all' mode for every input)
results: all
	@rm -f results.txt
	@for f in inputs/*.txt; do \
		echo "Input: $$f (quantum 2)" >> results.txt; \
		./scheduler $$f all 2 | sed -n '/COMPARISON/,/^$$/p' >> results.txt; \
	done
	@cat results.txt

clean:
	rm -f scheduler logger report schedule.log

.PHONY: all clean results
