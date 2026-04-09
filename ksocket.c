// Group Details:(ONLY ONE MEMBER)
//   Member Name        : Rakshita
//   Member Roll Number : 23CS30043

#include "ksocket.h"
#include <errno.h>

static int shmid = -1;
static SharedMemory *shm = NULL;

int ktp_errno = 0;

static void attach_shared_memory(void)
{
    if (shmid != -1)
        return;

    key_t key = ftok(".", 'K');
    shmid = shmget(key, sizeof(SharedMemory), 0666);
    if (shmid < 0)
    {
        perror("ksocket: shmget failed — is initksocket running?");
        exit(1);
    }
    shm = (SharedMemory *)shmat(shmid, NULL, 0);
    if (shm == (void *)-1)
    {
        perror("ksocket: shmat failed");
        exit(1);
    }
}

void k_get_stats(long *transmissions, long *messages)
{
    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);
    *transmissions = shm->total_transmissions;
    *messages = shm->total_messages;
    pthread_mutex_unlock(&shm->lock);
}

int k_socket(int domain, int type, int protocol)
{
    if (type != SOCK_KTP || domain != AF_INET)
    {
        errno = EINVAL;
        return -1;
    }

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);

    for (int i = 0; i < MAX_SOCKETS; i++)
    {
        if (shm->sockets[i].is_free)
        {
            KTPSocket *s = &shm->sockets[i];
            memset(s, 0, sizeof(KTPSocket));

            s->is_free = 0;
            s->pid = getpid();
            s->udp_sockfd = -1;
            s->is_bound = 0;
            s->needs_bind = 0;
            s->send_front = 0;
            s->send_rear = 0;
            s->recv_front = 0;
            s->recv_rear = 0;
            s->nospace_flag = 0;

            s->swnd.window_size = BUFFER_SIZE;
            s->swnd.base = 0;
            s->swnd.next_seq = 1;

            s->rwnd.window_size = BUFFER_SIZE;
            s->rwnd.last_ack = 0;
            s->rwnd.next_expected = 1;

            for (int j = 0; j < BUFFER_SIZE; j++)
            {
                s->send_time[j] = 0;
                memset(&s->send_buffer[j], 0, sizeof(KTPPacket));
                memset(&s->recv_buffer[j], 0, sizeof(KTPPacket));
            }

            pthread_mutex_unlock(&shm->lock);
            return i; /* socket descriptor = slot index */
        }
    }

    pthread_mutex_unlock(&shm->lock);
    ktp_errno = ENOSPACE;
    errno = ENOSPACE;
    return -1;
}

int k_bind(int sockfd, char *src_ip, int src_port,
           char *dest_ip, int dest_port)
{
    if (sockfd < 0 || sockfd >= MAX_SOCKETS)
    {
        errno = EINVAL;
        return -1;
    }

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);

    KTPSocket *sock = &shm->sockets[sockfd];
    if (sock->is_free)
    {
        pthread_mutex_unlock(&shm->lock);
        errno = EINVAL;
        return -1;
    }

    memset(&sock->src_addr, 0, sizeof(struct sockaddr_in));
    sock->src_addr.sin_family = AF_INET;
    sock->src_addr.sin_port = htons(src_port);
    sock->src_addr.sin_addr.s_addr = inet_addr(src_ip);

    memset(&sock->dest_addr, 0, sizeof(struct sockaddr_in));
    sock->dest_addr.sin_family = AF_INET;
    sock->dest_addr.sin_port = htons(dest_port);
    sock->dest_addr.sin_addr.s_addr = inet_addr(dest_ip);

    sock->needs_bind = 1; /* signal Thread R to create fd and bind */

    pthread_mutex_unlock(&shm->lock);

    /* Wait until Thread R has bound the socket */
    printf("k_bind: waiting for Thread R to bind slot %d to port %d...\n",
           sockfd, src_port);
    while (1)
    {
        usleep(10000); /* 10 ms poll */
        pthread_mutex_lock(&shm->lock);
        int done = shm->sockets[sockfd].is_bound;
        pthread_mutex_unlock(&shm->lock);
        if (done)
            break;
    }
    printf("k_bind: slot %d bound successfully\n", sockfd);
    return 0;
}

int k_sendto(int sockfd, char *buffer)
{
    if (sockfd < 0 || sockfd >= MAX_SOCKETS)
    {
        errno = EINVAL;
        return -1;
    }

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);

    KTPSocket *sock = &shm->sockets[sockfd];
    if (sock->is_free)
    {
        pthread_mutex_unlock(&shm->lock);
        errno = EINVAL;
        return -1;
    }

    if (!sock->is_bound)
    {
        pthread_mutex_unlock(&shm->lock);
        ktp_errno = ENOTBOUND;
        errno = ENOTBOUND;
        return -1;
    }

    /* Check send buffer space */
    int next = (sock->send_rear + 1) % BUFFER_SIZE;
    if (next == sock->send_front)
    {
        pthread_mutex_unlock(&shm->lock);
        ktp_errno = ENOSPACE;
        errno = ENOSPACE;
        return -1;
    }

    /* Write message to send buffer */
    memset(&sock->send_buffer[sock->send_rear], 0, sizeof(KTPPacket));
    memcpy(sock->send_buffer[sock->send_rear].data, buffer, MESSAGE_SIZE);
    sock->send_buffer[sock->send_rear].header.type = DATA_MSG;
    sock->send_buffer[sock->send_rear].header.seq_no = 0; /* set by Thread S */
    sock->send_rear = next;

    shm->total_messages++;

    printf("k_sendto: buffered at slot %d (front=%d rear=%d)\n",
           (sock->send_rear - 1 + BUFFER_SIZE) % BUFFER_SIZE,
           sock->send_front, sock->send_rear);

    pthread_mutex_unlock(&shm->lock);
    return MESSAGE_SIZE;
}

int k_recvfrom(int sockfd, char *buffer)
{
    if (sockfd < 0 || sockfd >= MAX_SOCKETS)
    {
        errno = EINVAL;
        return -1;
    }

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);

    KTPSocket *sock = &shm->sockets[sockfd];
    if (sock->is_free)
    {
        pthread_mutex_unlock(&shm->lock);
        errno = EINVAL;
        return -1;
    }

    if (sock->recv_front == sock->recv_rear)
    {
        pthread_mutex_unlock(&shm->lock);
        ktp_errno = ENOMESSAGE;
        errno = ENOMESSAGE;
        return -1;
    }

    /* Copy MESSAGE_SIZE bytes — binary safe, no strlen */
    memcpy(buffer, sock->recv_buffer[sock->recv_front].data, MESSAGE_SIZE);

    printf("k_recvfrom: read slot %d seq=%d\n",
           sock->recv_front,
           sock->recv_buffer[sock->recv_front].header.seq_no);

    sock->recv_front = (sock->recv_front + 1) % BUFFER_SIZE;

    pthread_mutex_unlock(&shm->lock);
    return MESSAGE_SIZE;
}

int k_close(int sockfd)
{
    if (sockfd < 0 || sockfd >= MAX_SOCKETS)
    {
        errno = EINVAL;
        return -1;
    }

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);

    KTPSocket *sock = &shm->sockets[sockfd];
    if (!sock->is_free && sock->udp_sockfd > 0)
        close(sock->udp_sockfd);

    memset(sock, 0, sizeof(KTPSocket));
    sock->is_free = 1;
    sock->swnd.window_size = BUFFER_SIZE;
    sock->rwnd.window_size = BUFFER_SIZE;

    pthread_mutex_unlock(&shm->lock);
    return 0;
}

int k_send_done(int sockfd)
{
    if (sockfd < 0 || sockfd >= MAX_SOCKETS)
        return 1;

    attach_shared_memory();
    pthread_mutex_lock(&shm->lock);
    int done = (shm->sockets[sockfd].send_front ==
                shm->sockets[sockfd].send_rear);
    pthread_mutex_unlock(&shm->lock);
    return done;
}

int dropMessage(float p)
{
    float r = (float)rand() / (float)RAND_MAX;
    return (r < p) ? 1 : 0;
}