
#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define DEFAULT_INPUT "input.txt"

#define EOF_MARKER "KTP_EOF"

int main(int argc, char *argv[])
{
    if (argc < 5 || argc > 6)
    {
        fprintf(stderr,
                "Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> [input_file]\n",
                argv[0]);
        exit(1);
    }

    char *src_ip = argv[1];
    int src_port = atoi(argv[2]);
    char *dest_ip = argv[3];
    int dest_port = atoi(argv[4]);
    const char *filename = (argc == 6) ? argv[5] : DEFAULT_INPUT;

    /* ---- Open the file to send ---- */
    FILE *fp = fopen(filename, "rb");
    if (!fp)
    {
        perror("user1: fopen");
        exit(1);
    }

    /* ---- Create and bind KTP socket ---- */
    int sockfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (sockfd < 0)
    {
        perror("user1: k_socket");
        fclose(fp);
        exit(1);
    }

    if (k_bind(sockfd, src_ip, src_port, dest_ip, dest_port) < 0)
    {
        perror("user1: k_bind");
        fclose(fp);
        exit(1);
    }

    printf("User1: ready — %s:%d  ->  %s:%d   file: %s\n",
           src_ip, src_port, dest_ip, dest_port, filename);

    /* ---- Send file in MESSAGE_SIZE chunks ---- */
    char buf[MESSAGE_SIZE];
    int msg_count = 0;
    size_t n;

    while ((n = fread(buf, 1, MESSAGE_SIZE, fp)) > 0)
    {
        /* Zero-pad the last (possibly short) chunk */
        if (n < MESSAGE_SIZE)
            memset(buf + n, 0, MESSAGE_SIZE - n);

        while (k_sendto(sockfd, buf) < 0)
        {
            if (errno == ENOSPACE)
            {
                usleep(10000); /* 10 ms — wait for Thread S to drain the buffer */
                continue;
            }
            perror("user1: k_sendto");
            goto done;
        }
        msg_count++;
        printf("User1: queued message %d (%zu bytes)\n", msg_count, n);
    }

    if (ferror(fp))
        perror("user1: fread error");

done:
    fclose(fp);

    /* ---- Send EOF marker so user2 knows the transfer is complete ---- */
    memset(buf, 0, MESSAGE_SIZE);
    strncpy(buf, EOF_MARKER, MESSAGE_SIZE - 1);
    while (k_sendto(sockfd, buf) < 0)
    {
        if (errno == ENOSPACE)
        {
            usleep(10000);
            continue;
        }
        perror("user1: k_sendto EOF");
        break;
    }
    printf("User1: sent EOF marker after %d data messages\n", msg_count);

    printf("User1: waiting for send buffer to drain...\n");
    while (!k_send_done(sockfd))
        usleep(100000); /* check every 100 ms */

    printf("User1: all messages ACKed, closing.\n");
    long tx, msgs;
    k_get_stats(&tx, &msgs);
    printf("\n--- Transfer Statistics (P=%.2f) ---\n", (float)P);
    printf("Total messages      : %ld\n", msgs);
    printf("Total transmissions : %ld\n", tx);
    printf("Avg per message     : %.2f\n", msgs > 0 ? (double)tx / msgs : 0);

    k_close(sockfd);
    k_close(sockfd);
    return 0;
}