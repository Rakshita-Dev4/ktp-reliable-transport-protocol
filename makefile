SHELL := /bin/sh
CC := gcc
CFLAGS := -g -I. -Wall -pthread
LDFLAGS := -L. -lpthread
RM := rm -f
IP := 127.0.0.1
PORT1 := 5050
PORT2 := 5051
PORT3 := 8080
PORT4 := 8081

LIBNAME = libksocket.a
LIBOBJ = ksocket.o

INIT_EXEC = initk
USER1_EXEC = u1
USER2_EXEC = u2

FOUR_USERS ?= 0

all: library init user

library: $(LIBOBJ)
	ar rcs $(LIBNAME) $(LIBOBJ)
	@echo "Library $(LIBNAME) created successfully"

$(LIBOBJ): ksocket.c ksocket.h
	$(CC) $(CFLAGS) -c ksocket.c -o $(LIBOBJ)

init: library initksocket.c
	$(CC) $(CFLAGS) -o $(INIT_EXEC) initksocket.c $(LIBNAME) $(LDFLAGS)
	@echo "Init executable $(INIT_EXEC) created successfully"

user: library user1.c user2.c
	$(CC) $(CFLAGS) -o $(USER1_EXEC) user1.c $(LIBNAME) $(LDFLAGS)
	$(CC) $(CFLAGS) -o $(USER2_EXEC) user2.c $(LIBNAME) $(LDFLAGS)
	@echo "User executables created successfully"

runinit: init
	@echo "Starting KTP init process..."
	./$(INIT_EXEC)

runuser: user
	@echo "Starting KTP user applications..."
	gnome-terminal -- bash -c "cd $(CURDIR) && ./$(USER1_EXEC) $(IP) $(PORT1) $(IP) $(PORT2) input1.txt; exec bash"
	gnome-terminal -- bash -c "cd $(CURDIR) && ./$(USER2_EXEC) $(IP) $(PORT2) $(IP) $(PORT1) received1.txt; exec bash"
ifeq ($(FOUR_USERS), 1)
	gnome-terminal -- bash -c "cd $(CURDIR) && ./$(USER1_EXEC) $(IP) $(PORT3) $(IP) $(PORT4) input2.txt; exec bash"
	gnome-terminal -- bash -c "cd $(CURDIR) && ./$(USER2_EXEC) $(IP) $(PORT4) $(IP) $(PORT3) received2.txt; exec bash"
endif

clean:
	-$(RM) $(LIBOBJ) $(INIT_EXEC) $(USER1_EXEC) $(USER2_EXEC) received*.txt
	@echo "Cleanup completed"

deepclean: clean
	-$(RM) $(LIBNAME)
	@echo "Deep cleanup completed"

ipcclean:
	@echo "Cleaning IPC resources..."
	@ipcs -m | grep `whoami` | awk '{print $$2}' | xargs -r ipcrm -m
	@ipcs -s | grep `whoami` | awk '{print $$2}' | xargs -r ipcrm -s
	@echo "IPC resources cleaned"

help:
	@echo "Available targets:"
	@echo "  make              - Build library, init, and user executables"
	@echo "  make library      - Build only the static library"
	@echo "  make init         - Build init executable"
	@echo "  make user         - Build user executables"
	@echo "  make runinit      - Run init process"
	@echo "  make runuser      - Run 2 users (1 pair)"
	@echo "  make FOUR_USERS=1 runuser - Run 4 users (2 pairs)"
	@echo "  make clean        - Remove object files and executables"
	@echo "  make deepclean    - Remove library as well"
	@echo "  make ipcclean     - Clean shared memory and semaphores"

.PHONY: all library init user runinit runuser clean deepclean ipcclean help