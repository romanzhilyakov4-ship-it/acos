CC = gcc
CFLAGS = -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Werror -O2

all: server client observer

server: server.c
	$(CC) $(CFLAGS) $< -o $@

client: client.c
	$(CC) $(CFLAGS) $< -o $@

observer: client.c
	$(CC) $(CFLAGS) -DOBSERVER $< -o $@

test: all
	python3 tests/run.py

demo: all
	python3 tests/run.py --demo

clean:
	rm -f server client observer

.PHONY: all test demo clean
