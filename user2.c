
#include "ksocket.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>

/* Must match the marker in user1.c */
#define EOF_MARKER "KTP_EOF"
#define DEFAULT_OUTPUT "received.txt"

int main(int argc, char *argv[])
{
    if (argc < 5 || argc > 6)
    {
        fprintf(stderr,
                "Usage: %s <src_ip> <src_port> <dest_ip> <dest_port> [output_file]\n",
                argv[0]);
        exit(1);
    }

    char *src_ip = argv[1];
    int src_port = atoi(argv[2]);
    char *dest_ip = argv[3];
    int dest_port = atoi(argv[4]);
    const char *outfile = (argc == 6) ? argv[5] : DEFAULT_OUTPUT;

    /* ---- Create and bind KTP socket ---- */
    int sockfd = k_socket(AF_INET, SOCK_KTP, 0);
    if (sockfd < 0)
    {
        perror("user2: k_socket");
        exit(1);
    }

    if (k_bind(sockfd, src_ip, src_port, dest_ip, dest_port) < 0)
    {
        perror("user2: k_bind");
        exit(1);
    }

    printf("User2: ready — %s:%d  <-  %s:%d   writing to: %s\n",
           src_ip, src_port, dest_ip, dest_port, outfile);

    /* ---- Open output file ---- */
    FILE *fp = fopen(outfile, "wb");
    if (!fp)
    {
        perror("user2: fopen output");
        exit(1);
    }

    /* ---- Receive loop ---- */
    char buf[MESSAGE_SIZE];
    int msg_count = 0;

    while (1)
    {
        int n = k_recvfrom(sockfd, buf);

        if (n < 0)
        {
            if (errno == ENOMESSAGE)
            {

                usleep(10000);
                continue;
            }
            perror("user2: k_recvfrom");
            break;
        }

        /* Check for EOF marker — must come before writing to file */
        if (strncmp(buf, EOF_MARKER, strlen(EOF_MARKER)) == 0)
        {
            printf("User2: received EOF marker after %d messages\n", msg_count);
            break;
        }

        if (fwrite(buf, 1, MESSAGE_SIZE, fp) != MESSAGE_SIZE)
        {
            perror("user2: fwrite");
            break;
        }

        msg_count++;
        printf("User2: received message %d\n", msg_count);
    }

    fclose(fp);
    printf("User2: transfer complete — %d messages written to %s\n",
           msg_count, outfile);

    k_close(sockfd);
    return 0;
}