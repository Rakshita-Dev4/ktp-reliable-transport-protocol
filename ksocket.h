

#ifndef KSOCKET_H
#define KSOCKET_H

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <stdbool.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/types.h>
#include <pthread.h>
#include <time.h>
#include <sys/time.h>

/* ---- Protocol constants ---- */
#define SOCK_KTP 256
#define MAX_SOCKETS 10
#define BUFFER_SIZE 10   /* number of message slots in send/recv buffers */
#define MESSAGE_SIZE 512 /* fixed payload size in bytes                  */
#define DATA_MSG 1
#define ACK_MSG 2

#define T 5   /* retransmission timeout in seconds */
#define P 0.1 /* simulated drop probability (0.0 – 1.0) */

#define ENOSPACE 1001   /* no free socket slot / send buffer full */
#define ENOMESSAGE 1002 /* no message waiting in recv buffer      */
#define ENOTBOUND 1003  /* k_sendto called before k_bind          */

typedef struct __attribute__((packed))
{
    unsigned char seq_no; /* sequence number of this DATA packet  */
    unsigned char type;   /* DATA_MSG or ACK_MSG                  */
    unsigned char rwnd;   /* receiver window size (piggybacked)   */
    unsigned char ack_no; /* cumulative ACK sequence number       */
} KTPHeader;

typedef struct __attribute__((packed))
{
    KTPHeader header;
    char data[MESSAGE_SIZE];
} KTPPacket;

typedef struct
{
    int window_size;                       /* current swnd size             */
    unsigned char seq_number[BUFFER_SIZE]; /* seq numbers sent but unACKed  */
    unsigned char base;                    /* oldest unACKed seq number      */
    unsigned char next_seq;                /* next seq number to assign      */
} SendWindow;

typedef struct
{
    int window_size;                         /* current rwnd size              */
    unsigned char expected_seq[BUFFER_SIZE]; /* seq numbers expected           */
    unsigned char last_ack;                  /* last cumulative ACK sent       */
    unsigned char next_expected;             /* next in-order seq expected     */
} RecvWindow;

typedef struct
{
    int is_free;
    pid_t pid;
    int udp_sockfd;

    struct sockaddr_in src_addr;
    struct sockaddr_in dest_addr;
    int is_bound;
    int needs_bind; // ADD THIS

    KTPPacket send_buffer[BUFFER_SIZE];
    int send_front;
    int send_rear;

    KTPPacket recv_buffer[BUFFER_SIZE];
    int recv_front;
    int recv_rear;

    SendWindow swnd;
    RecvWindow rwnd;

    long send_time[BUFFER_SIZE];
    int nospace_flag;
} KTPSocket;

typedef struct
{
    KTPSocket sockets[MAX_SOCKETS];
    pthread_mutex_t lock;
    long total_transmissions;
    long total_messages;
} SharedMemory;

extern int ktp_errno;

int k_socket(int domain, int type, int protocol);
int k_bind(int sockfd, char *src_ip, int src_port,
           char *dest_ip, int dest_port);
int k_sendto(int sockfd, char *buffer);
int k_recvfrom(int sockfd, char *buffer);
int k_close(int sockfd);
void k_get_stats(long *transmissions, long *messages);

int dropMessage(float p);

int k_send_done(int sockfd);

#endif