// Group Details:(ONLY ONE MEMBER)
//   Member Name        : Rakshita
//   Member Roll Number : 23CS30043
#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/select.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <errno.h>
#include <pthread.h>
#include <time.h>

#define MAX_HOLD BUFFER_SIZE

typedef struct
{
    KTPPacket pkts[MAX_HOLD];
    int count;
} HoldBuffer;

static HoldBuffer hold[MAX_SOCKETS];
static int shmid = -1;
static SharedMemory *shm = NULL;
static pthread_t thread_R_id, thread_S_id;
static int init_pid;
static int gc_pid = -1;

void *thread_R(void *arg);
void *thread_S(void *arg);
void garbage_collector(void);
static void cleanup_handler(int sig);
static void send_ack(KTPSocket *sock, unsigned char ack_no);
static void process_data_message(int slot, KTPSocket *sock,
                                 KTPPacket *packet,
                                 struct sockaddr_in *sender_addr);
static void process_ack_message(KTPSocket *sock, KTPPacket *packet);
static void check_nospace(void);

static int seq_le(unsigned char a, unsigned char b)
{
    return ((signed char)(a - b)) <= 0;
}

static int init_shared_memory(void)
{
    key_t key = ftok(".", 'K');
    shmid = shmget(key, sizeof(SharedMemory), IPC_CREAT | 0666);
    if (shmid < 0)
    {
        perror("shmget failed");
        return -1;
    }

    shm = (SharedMemory *)shmat(shmid, NULL, 0);
    if (shm == (void *)-1)
    {
        perror("shmat failed");
        return -1;
    }

    memset(shm, 0, sizeof(SharedMemory));
    shm->total_transmissions = 0;
    shm->total_messages = 0;

    for (int i = 0; i < MAX_SOCKETS; i++)
    {
        shm->sockets[i].is_free = 1;
        shm->sockets[i].udp_sockfd = -1;
        shm->sockets[i].pid = -1;
        shm->sockets[i].is_bound = 0;
        shm->sockets[i].needs_bind = 0;
        shm->sockets[i].send_front = 0;
        shm->sockets[i].send_rear = 0;
        shm->sockets[i].recv_front = 0;
        shm->sockets[i].recv_rear = 0;
        shm->sockets[i].nospace_flag = 0;

        shm->sockets[i].swnd.window_size = BUFFER_SIZE;
        shm->sockets[i].swnd.base = 0;
        shm->sockets[i].swnd.next_seq = 1;
        memset(shm->sockets[i].swnd.seq_number, 0, BUFFER_SIZE);

        shm->sockets[i].rwnd.window_size = BUFFER_SIZE;
        shm->sockets[i].rwnd.last_ack = 0;
        shm->sockets[i].rwnd.next_expected = 1;
        memset(shm->sockets[i].rwnd.expected_seq, 0, BUFFER_SIZE);

        for (int j = 0; j < BUFFER_SIZE; j++)
        {
            shm->sockets[i].send_time[j] = 0;
            memset(&shm->sockets[i].send_buffer[j], 0, sizeof(KTPPacket));
            memset(&shm->sockets[i].recv_buffer[j], 0, sizeof(KTPPacket));
        }

        hold[i].count = 0;
        memset(hold[i].pkts, 0, sizeof(hold[i].pkts));
    }

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
    pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    pthread_mutex_init(&shm->lock, &attr);
    pthread_mutexattr_destroy(&attr);

    return 0;
}

static void send_ack(KTPSocket *sock, unsigned char ack_no)
{
    KTPPacket ack_pkt;
    memset(&ack_pkt, 0, sizeof(KTPPacket));

    int used;
    if (sock->recv_rear >= sock->recv_front)
        used = sock->recv_rear - sock->recv_front;
    else
        used = BUFFER_SIZE - sock->recv_front + sock->recv_rear;
    int free_space = BUFFER_SIZE - used - 1;
    if (free_space < 0)
        free_space = 0;

    ack_pkt.header.type = ACK_MSG;
    ack_pkt.header.ack_no = ack_no;
    ack_pkt.header.rwnd = (unsigned char)free_space;
    ack_pkt.header.seq_no = 0;

    int n = sendto(sock->udp_sockfd, &ack_pkt, sizeof(KTPPacket), 0,
                   (struct sockaddr *)&sock->dest_addr,
                   sizeof(struct sockaddr_in));
    if (n > 0)
        printf("Thread R: Sent ACK ack_no=%d rwnd=%d\n", ack_no, free_space);
    else
        perror("Thread R: send_ack failed");
}

static void flush_hold_buffer(int slot, KTPSocket *sock)
{
    int progress = 1;
    while (progress)
    {
        progress = 0;
        for (int h = 0; h < hold[slot].count; h++)
        {
            if (hold[slot].pkts[h].header.seq_no == sock->rwnd.next_expected)
            {
                int next_rear = (sock->recv_rear + 1) % BUFFER_SIZE;
                if (next_rear == sock->recv_front)
                    break;

                memcpy(&sock->recv_buffer[sock->recv_rear],
                       &hold[slot].pkts[h], sizeof(KTPPacket));
                sock->recv_rear = next_rear;

                sock->rwnd.last_ack = sock->rwnd.next_expected;
                sock->rwnd.next_expected = sock->rwnd.next_expected + 1;

                hold[slot].pkts[h] = hold[slot].pkts[hold[slot].count - 1];
                hold[slot].count--;

                printf("Thread R: Flushed held seq=%d to recv_buffer\n",
                       sock->rwnd.last_ack);
                progress = 1;
                break;
            }
        }
    }
}

static void check_nospace(void)
{
    pthread_mutex_lock(&shm->lock);
    for (int i = 0; i < MAX_SOCKETS; i++)
    {
        KTPSocket *sock = &shm->sockets[i];
        if (sock->is_free || !sock->nospace_flag || sock->udp_sockfd < 0)
            continue;

        int used;
        if (sock->recv_rear >= sock->recv_front)
            used = sock->recv_rear - sock->recv_front;
        else
            used = BUFFER_SIZE - sock->recv_front + sock->recv_rear;
        int free_space = BUFFER_SIZE - used - 1;

        if (free_space > 0)
        {
            printf("Thread R: nospace cleared for socket %d, "
                   "sending dup ACK last_ack=%d rwnd=%d\n",
                   i, sock->rwnd.last_ack, free_space);
            send_ack(sock, sock->rwnd.last_ack);
            sock->nospace_flag = 0;
        }
    }
    pthread_mutex_unlock(&shm->lock);
}

static void process_data_message(int slot, KTPSocket *sock,
                                 KTPPacket *packet,
                                 struct sockaddr_in *sender_addr)
{
    if (sender_addr->sin_addr.s_addr != sock->dest_addr.sin_addr.s_addr ||
        sender_addr->sin_port != sock->dest_addr.sin_port)
    {
        printf("Thread R: Packet from unknown source, ignoring\n");
        return;
    }

    unsigned char seq = packet->header.seq_no;
    printf("Thread R: Received DATA seq=%d expected=%d\n",
           seq, sock->rwnd.next_expected);

    /* Duplicate check — recv_buffer */
    int i = sock->recv_front;
    while (i != sock->recv_rear)
    {
        if (sock->recv_buffer[i].header.seq_no == seq)
        {
            printf("Thread R: Duplicate seq=%d (in recv_buffer), sending ACK\n", seq);
            send_ack(sock, sock->rwnd.last_ack);
            return;
        }
        i = (i + 1) % BUFFER_SIZE;
    }

    /* Duplicate check — hold buffer */
    for (int h = 0; h < hold[slot].count; h++)
    {
        if (hold[slot].pkts[h].header.seq_no == seq)
        {
            printf("Thread R: Duplicate seq=%d (in hold), ignoring\n", seq);
            return;
        }
    }

    if (seq == sock->rwnd.next_expected)
    {
        int next_rear = (sock->recv_rear + 1) % BUFFER_SIZE;
        if (next_rear == sock->recv_front)
        {
            sock->nospace_flag = 1;
            printf("Thread R: recv_buffer full, dropping in-order seq=%d\n", seq);
            send_ack(sock, sock->rwnd.last_ack);
            return;
        }
        memcpy(&sock->recv_buffer[sock->recv_rear], packet, sizeof(KTPPacket));
        sock->recv_rear = next_rear;

        sock->rwnd.last_ack = seq;
        sock->rwnd.next_expected = seq + 1;

        printf("Thread R: Stored in-order seq=%d\n", seq);
        flush_hold_buffer(slot, sock);
        send_ack(sock, sock->rwnd.last_ack);
    }
    else
    {
        unsigned char win_end = sock->rwnd.next_expected +
                                (unsigned char)sock->rwnd.window_size - 1;
        int within_window = seq_le(sock->rwnd.next_expected, seq) &&
                            seq_le(seq, win_end);

        if (within_window && hold[slot].count < MAX_HOLD)
        {
            memcpy(&hold[slot].pkts[hold[slot].count], packet, sizeof(KTPPacket));
            hold[slot].count++;
            printf("Thread R: Held out-of-order seq=%d (expected %d)\n",
                   seq, sock->rwnd.next_expected);
        }
        else
        {
            printf("Thread R: Out-of-order seq=%d outside window or hold full, dropped\n",
                   seq);
        }
    }

    /* Update nospace flag */
    int used;
    if (sock->recv_rear >= sock->recv_front)
        used = sock->recv_rear - sock->recv_front;
    else
        used = BUFFER_SIZE - sock->recv_front + sock->recv_rear;
    if (BUFFER_SIZE - used - 1 == 0)
        sock->nospace_flag = 1;
}

static void process_ack_message(KTPSocket *sock, KTPPacket *packet)
{
    unsigned char ack = packet->header.ack_no;
    unsigned char rwnd_size = packet->header.rwnd;

    printf("Thread R: Received ACK ack_no=%d rwnd=%d\n", ack, rwnd_size);

    sock->swnd.window_size = (int)rwnd_size;

    int removed = 0;
    while (sock->send_front != sock->send_rear)
    {
        unsigned char front_seq =
            sock->send_buffer[sock->send_front].header.seq_no;
        if (front_seq == 0)
            break;

        if (seq_le(front_seq, ack))
        {
            printf("Thread R: ACKed seq=%d, removing from send buffer\n", front_seq);
            memset(&sock->send_buffer[sock->send_front], 0, sizeof(KTPPacket));
            sock->send_time[sock->send_front] = 0;
            sock->send_front = (sock->send_front + 1) % BUFFER_SIZE;
            removed++;
        }
        else
            break;
    }

    if (removed)
        printf("Thread R: Removed %d ACKed messages, front=%d rear=%d\n",
               removed, sock->send_front, sock->send_rear);
}

void *thread_R(void *arg)
{
    printf("Thread R: Started\n");

    fd_set readfds;
    struct timeval timeout;
    KTPPacket recv_packet;
    struct sockaddr_in sender_addr;
    socklen_t addr_len = sizeof(sender_addr);

    while (1)
    {
        /* Create/bind newly requested sockets */
        pthread_mutex_lock(&shm->lock);
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            KTPSocket *s = &shm->sockets[i];
            if (!s->is_free && s->needs_bind && s->udp_sockfd == -1)
            {
                int fd = socket(AF_INET, SOCK_DGRAM, 0);
                if (fd < 0)
                {
                    perror("Thread R: socket() failed");
                    continue;
                }

                if (bind(fd, (struct sockaddr *)&s->src_addr,
                         sizeof(s->src_addr)) < 0)
                {
                    perror("Thread R: bind() failed");
                    close(fd);
                    continue;
                }

                s->udp_sockfd = fd;
                s->is_bound = 1;
                s->needs_bind = 0;
                printf("Thread R: created fd=%d and bound slot %d to port %d\n",
                       fd, i, ntohs(s->src_addr.sin_port));
            }
        }
        pthread_mutex_unlock(&shm->lock);

        /* Build fd_set */
        FD_ZERO(&readfds);
        int max_fd = 0;

        pthread_mutex_lock(&shm->lock);
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            KTPSocket *s = &shm->sockets[i];
            if (!s->is_free && s->udp_sockfd > 0)
            {
                FD_SET(s->udp_sockfd, &readfds);
                if (s->udp_sockfd > max_fd)
                    max_fd = s->udp_sockfd;
            }
        }
        pthread_mutex_unlock(&shm->lock);

        if (max_fd == 0)
        {
            usleep(100000);
            check_nospace();
            continue;
        }

        timeout.tv_sec = 0;
        timeout.tv_usec = 500000;

        int activity = select(max_fd + 1, &readfds, NULL, NULL, &timeout);

        if (activity < 0)
        {
            if (errno == EINTR)
                continue;
            perror("Thread R: select error");
            break;
        }

        if (activity == 0)
        {
            check_nospace();
            continue;
        }

        /* Process incoming packets */
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            pthread_mutex_lock(&shm->lock);
            KTPSocket *sock = &shm->sockets[i];

            if (sock->is_free || sock->udp_sockfd < 0)
            {
                pthread_mutex_unlock(&shm->lock);
                continue;
            }
            int sockfd = sock->udp_sockfd;
            pthread_mutex_unlock(&shm->lock);

            if (!FD_ISSET(sockfd, &readfds))
                continue;

            memset(&recv_packet, 0, sizeof(KTPPacket));
            int n = recvfrom(sockfd, &recv_packet, sizeof(KTPPacket), 0,
                             (struct sockaddr *)&sender_addr, &addr_len);
            if (n < 0)
            {
                if (errno == EBADF)
                {
                    pthread_mutex_lock(&shm->lock);
                    if (!shm->sockets[i].is_free)
                        shm->sockets[i].udp_sockfd = -1;
                    pthread_mutex_unlock(&shm->lock);
                }
                continue;
            }

            /* dropMessage called ONCE before type dispatch */
            if (dropMessage(P))
            {
                printf("Thread R: Dropped packet (simulated loss) type=%d\n",
                       recv_packet.header.type);
            }
            else
            {
                pthread_mutex_lock(&shm->lock);
                sock = &shm->sockets[i];

                if (recv_packet.header.type == DATA_MSG)
                    process_data_message(i, sock, &recv_packet, &sender_addr);
                else if (recv_packet.header.type == ACK_MSG)
                    process_ack_message(sock, &recv_packet);

                pthread_mutex_unlock(&shm->lock);
            }
        }

        check_nospace();
    }
    return NULL;
}

void *thread_S(void *arg)
{
    printf("Thread S: Started\n");

    struct timespec half_t;
    half_t.tv_sec = T / 2;
    half_t.tv_nsec = 0;

    while (1)
    {
        nanosleep(&half_t, NULL);

        struct timeval now;
        gettimeofday(&now, NULL);

        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            pthread_mutex_lock(&shm->lock);
            KTPSocket *sock = &shm->sockets[i];

            if (sock->is_free || !sock->is_bound || sock->udp_sockfd < 0)
            {
                pthread_mutex_unlock(&shm->lock);
                continue;
            }

            /* Check for timeout */
            int timeout_occurred = 0;
            int j = sock->send_front;
            while (j != sock->send_rear)
            {
                if (sock->send_time[j] > 0)
                {
                    long elapsed = (long)now.tv_sec - (long)sock->send_time[j];
                    if (elapsed >= (long)T)
                    {
                        timeout_occurred = 1;
                        break;
                    }
                }
                j = (j + 1) % BUFFER_SIZE;
            }

            if (timeout_occurred)
            {
                printf("Thread S: Timeout on socket %d, retransmitting swnd\n", i);
                int k = sock->send_front;
                while (k != sock->send_rear)
                {
                    if (sock->send_buffer[k].header.seq_no != 0 &&
                        sock->send_time[k] > 0)
                    {
                        KTPPacket pkt;
                        memcpy(&pkt, &sock->send_buffer[k], sizeof(KTPPacket));
                        int n = sendto(sock->udp_sockfd, &pkt, sizeof(KTPPacket), 0,
                                       (struct sockaddr *)&sock->dest_addr,
                                       sizeof(struct sockaddr_in));
                        if (n > 0)
                        {
                            sock->send_time[k] = now.tv_sec;
                            shm->total_transmissions++;
                            printf("Thread S: Retransmitted seq=%d\n",
                                   pkt.header.seq_no);
                        }
                    }
                    k = (k + 1) % BUFFER_SIZE;
                }
                pthread_mutex_unlock(&shm->lock);
                continue;
            }

            /* Send new messages up to window limit */
            int in_window = 0;
            j = sock->send_front;
            while (j != sock->send_rear)
            {
                if (sock->send_time[j] > 0)
                    in_window++;
                j = (j + 1) % BUFFER_SIZE;
            }

            while (in_window < sock->swnd.window_size)
            {
                int send_idx = sock->send_front;
                int found = 0;
                while (send_idx != sock->send_rear)
                {
                    if (sock->send_time[send_idx] == 0)
                    {
                        found = 1;
                        break;
                    }
                    send_idx = (send_idx + 1) % BUFFER_SIZE;
                }
                if (!found)
                    break;

                KTPPacket pkt;
                memcpy(&pkt, &sock->send_buffer[send_idx], sizeof(KTPPacket));

                if (pkt.header.seq_no == 0)
                {
                    pkt.header.seq_no = sock->swnd.next_seq;
                    sock->send_buffer[send_idx].header.seq_no = sock->swnd.next_seq;
                    sock->swnd.next_seq++;
                }
                pkt.header.type = DATA_MSG;

                int n = sendto(sock->udp_sockfd, &pkt, sizeof(KTPPacket), 0,
                               (struct sockaddr *)&sock->dest_addr,
                               sizeof(struct sockaddr_in));
                if (n > 0)
                {
                    sock->send_time[send_idx] = now.tv_sec;
                    in_window++;
                    shm->total_transmissions++;
                    printf("Thread S: Sent seq=%d (slot %d), in_window=%d/%d\n",
                           pkt.header.seq_no, send_idx,
                           in_window, sock->swnd.window_size);
                }
                else
                {
                    perror("Thread S: sendto failed");
                    break;
                }
            }

            pthread_mutex_unlock(&shm->lock);
        }
    }
    return NULL;
}

void garbage_collector(void)
{
    printf("Garbage Collector: Started (pid=%d)\n", getpid());

    while (1)
    {
        sleep(10);

        pthread_mutex_lock(&shm->lock);
        for (int i = 0; i < MAX_SOCKETS; i++)
        {
            if (!shm->sockets[i].is_free && shm->sockets[i].pid > 0)
            {
                if (kill(shm->sockets[i].pid, 0) == -1 && errno == ESRCH)
                {
                    printf("GC: Process %d dead, cleaning socket %d\n",
                           shm->sockets[i].pid, i);
                    if (shm->sockets[i].udp_sockfd > 0)
                        close(shm->sockets[i].udp_sockfd);
                    memset(&shm->sockets[i], 0, sizeof(KTPSocket));
                    shm->sockets[i].is_free = 1;
                    hold[i].count = 0;
                }
            }
        }
        pthread_mutex_unlock(&shm->lock);
    }
}

static void cleanup_handler(int sig)
{
    printf("Init: Signal %d received, shutting down...\n", sig);

    pthread_cancel(thread_R_id);
    pthread_cancel(thread_S_id);
    pthread_join(thread_R_id, NULL);
    pthread_join(thread_S_id, NULL);

    if (gc_pid > 0)
        kill(gc_pid, SIGTERM);

    if (shm != NULL)
    {
        pthread_mutex_destroy(&shm->lock);
        shmdt(shm);
        shmctl(shmid, IPC_RMID, NULL);
    }
    exit(0);
}

int main(void)
{
    printf("KTP Init Process: Starting (pid=%d)...\n", getpid());
    init_pid = getpid();

    srand((unsigned int)time(NULL));

    signal(SIGINT, cleanup_handler);
    signal(SIGTERM, cleanup_handler);

    if (init_shared_memory() < 0)
    {
        fprintf(stderr, "Failed to initialise shared memory\n");
        exit(1);
    }
    printf("Shared memory initialised (shmid=%d)\n", shmid);

    if (pthread_create(&thread_R_id, NULL, thread_R, NULL) != 0)
    {
        perror("Failed to create Thread R");
        exit(1);
    }
    printf("Thread R created\n");

    if (pthread_create(&thread_S_id, NULL, thread_S, NULL) != 0)
    {
        perror("Failed to create Thread S");
        exit(1);
    }
    printf("Thread S created\n");

    gc_pid = fork();
    if (gc_pid == 0)
    {
        garbage_collector();
        exit(0);
    }
    else if (gc_pid < 0)
    {
        perror("Failed to fork GC");
        exit(1);
    }
    printf("Garbage Collector started (pid=%d)\n", gc_pid);

    pthread_join(thread_R_id, NULL);
    pthread_join(thread_S_id, NULL);
    wait(NULL);

    cleanup_handler(0);
    return 0;
}