#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t interrupted;

static void on_signal(int number)
{
    interrupted = number;
}

static int number(const char *text, long min, long max, long *value)
{
    char *end;
    errno = 0;
    long n = strtol(text, &end, 10);
    if (end == text || *end || errno || n < min || n > max)
    {
        return -1;
    }
    *value = n;
    return 0;
}

static int64_t milliseconds(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

// Повторное получение задания не меняет выбранную длительность
static int duration(unsigned int seed, unsigned int seller, unsigned int sale,
    int minimum, int maximum)
{
    uint32_t value = seed ^ (seller * UINT32_C(0x9e3779b9)) ^
        (sale * UINT32_C(0x85ebca6b));
    value ^= value >> 16;
    value *= UINT32_C(0x7feb352d);
    value ^= value >> 15;
    value *= UINT32_C(0x846ca68b);
    value ^= value >> 16;
    return minimum + (int)(value % (unsigned int)(maximum - minimum + 1));
}

static void send_text(int fd, const char *text)
{
    send(fd, text, strlen(text), 0);
}

int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "--help"))
    {
#ifdef OBSERVER
        puts("Запуск: ./observer SERVER_IP PORT");
#else
        puts("Запуск: ./client SERVER_IP PORT watch | buyer NUMBER | seller NUMBER");
#endif
        return 0;
    }
    long port, id = 0;
    int role;
#ifdef OBSERVER
    if (argc != 3 || number(argv[2], 1, 65535, &port))
    {
        fprintf(stderr, "Запуск: ./observer SERVER_IP PORT\n");
        return 1;
    }
    role = 0;
#else
    if ((argc != 4 && argc != 5) || number(argv[2], 1, 65535, &port))
    {
        fprintf(stderr, "Запуск: ./client SERVER_IP PORT watch | buyer NUMBER | seller NUMBER\n");
        return 1;
    }
    if (argc == 4 && !strcmp(argv[3], "watch"))
    {
        role = 0;
    }
    else if (argc == 5 && !strcmp(argv[3], "buyer") && !number(argv[4], 1, 100, &id))
    {
        role = 1;
    }
    else if (argc == 5 && !strcmp(argv[3], "seller") && !number(argv[4], 1, 3, &id))
    {
        role = 2;
    }
    else
    {
        return 1;
    }
#endif

    struct sockaddr_in address =
    {
        .sin_family = AF_INET,
        .sin_port = htons((uint16_t)port)
    };
    if (inet_pton(AF_INET, argv[1], &address.sin_addr) != 1)
    {
        fprintf(stderr, "Некорректный IPv4-адрес\n");
        return 1;
    }
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0 || connect(fd, (struct sockaddr *)&address, sizeof(address)) != 0)
    {
        perror("UDP");
        if (fd >= 0)
        {
            close(fd);
        }
        return 1;
    }
    struct sigaction action =
    {
        .sa_handler = on_signal
    };
    sigemptyset(&action.sa_mask);
    sigaction(SIGINT, &action, NULL);
    sigaction(SIGTERM, &action, NULL);
    setvbuf(stdout, NULL, _IOLBF, 0);

    char hello[64];
    if (role == 0)
    {
        snprintf(hello, sizeof(hello), "WATCH");
    }
    else
    {
        snprintf(hello, sizeof(hello), "HELLO %s %ld", role == 1 ? "buyer" : "seller", id);
    }
    int route[3] =
    {
        0
    };
    int known = 0, ready = 0, previous_task = -1, received_event = 0;
    int64_t last_send = 0, last_reply = milliseconds();
    while (!interrupted)
    {
        int64_t now = milliseconds();
        if (now - last_send >= 200)
        {
            send_text(fd, ready ? "PING" : hello);
            last_send = now;
        }
        if (ready && now - last_reply > 4000)
        {
            fprintf(stderr, "Сервер больше не отвечает\n");
            close(fd);
            return 1;
        }
        struct pollfd pollfd =
        {
            .fd = fd,
            .events = POLLIN
        };
        int result = poll(&pollfd, 1, 50);
        if (result <= 0)
        {
            continue;
        }
        char line[512];
        ssize_t size = recv(fd, line, sizeof(line) - 1, 0);
        if (size < 0)
        {
            if (errno != EINTR && errno != ECONNREFUSED && errno != EAGAIN)
            {
                perror("Приём UDP");
            }
            continue;
        }
        if (size == 0 || memchr(line, '\0', (size_t)size))
        {
            continue;
        }
        line[size] = '\0';
        while (size > 0 && (line[size - 1] == '\n' || line[size - 1] == '\r'))
        {
            line[--size] = '\0';
        }
        last_reply = milliseconds();
        if (!strncmp(line, "WELCOME BUYER ", 14))
        {
            int person, length, a, b, c, position;
            if (sscanf(line, "WELCOME BUYER %d %d %d %d %d %d",
                &person, &length, &a, &b, &c, &position) != 6 ||
                person != id || length < 1 || length > 3 ||
                a < 1 || a > 3 || (length > 1 && (b < 1 || b > 3)) ||
                (length > 2 && (c < 1 || c > 3)) || position < 0 || position > length)
            {
                break;
            }
            route[0] = a;
            route[1] = b;
            route[2] = c;
            known = length;
            if (!ready)
            {
                printf("Покупатель %ld: подключён, выполнено покупок: %d\n", id, position);
            }
            ready = 1;
        }
        else if (!strncmp(line, "WELCOME ", 8))
        {
            if (!ready)
            {
                puts("Подключение установлено");
            }
            ready = 1;
        }
        else if (!strcmp(line, "PONG"))
        {
            continue;
        }
        else if (!strncmp(line, "INFO ", 5))
        {
            puts(line + 5);
        }
        else if (!strncmp(line, "EVENT ", 6) && role == 0)
        {
            int seq, index = 0;
            if (sscanf(line, "EVENT %d %n", &seq, &index) == 1 && index && seq > 0)
            {
                if (seq == received_event + 1)
                {
                    puts(line + index);
                    received_event = seq;
                }
                if (seq <= received_event)
                {
                    char answer[48];
                    snprintf(answer, sizeof(answer), "ACK %d", seq);
                    send_text(fd, answer);
                }
            }
        }
        else if (!strcmp(line, "STOP"))
        {
            send_text(fd, "BYE");
            puts("Работа завершена");
            close(fd);
            return 0;
        }
        else if (!strncmp(line, "ERROR ", 6))
        {
            fprintf(stderr, "%s\n", line);
            break;
        }
        else if (!strncmp(line, "TASK ", 5))
        {
            unsigned int task, seed, sale;
            int step, low, high, answer = -1;
            if (role == 1 && sscanf(line, "TASK %u BUY %d", &task, &step) == 2 &&
                known > 0 && step >= 0 && step < known)
            {
                answer = route[step];
            }
            else if (role == 2 && sscanf(line, "TASK %u SERVE %d %d %u %u",
                &task, &low, &high, &seed, &sale) == 5 &&
                low >= 1 && high >= low && high <= 10000)
            {
                answer = duration(seed, (unsigned int)id, sale, low, high);
            }
            if (answer >= 0)
            {
                if (previous_task != (int)task)
                {
                    printf("%s %ld: ответ на задание %u = %d\n",
                        role == 1 ? "Покупатель" : "Продавец", id, task, answer);
                }
                previous_task = (int)task;
                char reply[80];
                snprintf(reply, sizeof(reply), "RESULT %u %d", task, answer);
                send_text(fd, reply);
            }
        }
    }
    close(fd);
    return interrupted ? 128 + interrupted : 1;
}
