#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define DEPTS 3
#define BUYERS 100
#define PEERS 180
#define LINE 320
#define NEVER INT64_MAX

enum BuyerState
{
    FUTURE,
    WAITING,
    SERVING,
    READY,
    LEFT,
    REJECTED
};

enum PeerRole
{
    UNKNOWN,
    BUYER,
    SELLER,
    WATCHER
};

// Покупатели и отделы хранят те же данные, что и в предыдущих заданиях
struct Buyer
{
    int route[DEPTS];
    int length;
    int position;
    enum BuyerState state;
};

struct Dept
{
    int min;
    int max;
    int queue[BUYERS];
    int head;
    int tail;
    int buyer;
    int purchases;
    int64_t finish;
};

struct Shop
{
    int count;
    int interval;
    int closing;
    int delay;
    int closed;
    int trace;
    int error;
    int log_fd;
    unsigned int seed;
    int64_t now;
    struct Buyer buyers[BUYERS];
    struct Dept depts[DEPTS];
};

// Для каждого участника запоминаем адрес и состояние доставки
struct Peer
{
    struct sockaddr_in address;
    enum PeerRole role;
    int number;
    int used;
    int cursor;
    int64_t last_sent;
    int64_t last_seen;
    int bye;
};

// Задание сохраняется, пока не придёт ответ с тем же номером
struct Task
{
    int actor;
    int done;
    int result;
    unsigned int id;
    char text[128];
    int64_t last_sent;
};

struct Server
{
    struct Shop shop;
    int socket;
    struct Peer peers[PEERS];
    struct Task task;
    char (*history)[LINE];
    int history_count;
    int history_capacity;
    unsigned int next_id;
};

static volatile sig_atomic_t interrupted;

static void on_signal(int number)
{
    interrupted = number;
}

static int read_number(char **text, long min, long max, long *value)
{
    while (**text == ' ' || **text == '\t' || **text == '\r' || **text == '\n')
    {
        ++*text;
    }
    errno = 0;
    char *end;
    long number = strtol(*text, &end, 10);
    if (end == *text || errno == ERANGE || number < min || number > max ||
        (*end && *end != ' ' && *end != '\t' && *end != '\r' && *end != '\n'))
    {
        return -1;
    }
    *text = end;
    *value = number;
    return 0;
}

// Читает число в поле модели после проверки диапазона
static int read_int(char **text, int min, int max, int *value)
{
    long number;
    if (read_number(text, min, max, &number))
    {
        return -1;
    }
    *value = (int)number;
    return 0;
}

static int argument(const char *text, long min, long max, long *value)
{
    char *cursor = (char *)text;
    return read_number(&cursor, min, max, value) == 0 && *cursor == '\0' ? 0 : -1;
}

// Проверяем входной файл до запуска сервера и создания журнала
static int load_shop(const char *path, struct Shop *shop, struct stat *source)
{
    char buffer[65536];
    int fd = open(path, O_RDONLY | O_NONBLOCK);
    if (fd < 0)
    {
        perror("Входной файл");
        return -1;
    }
    if (fstat(fd, source) != 0 || !S_ISREG(source->st_mode))
    {
        dprintf(STDERR_FILENO, "Вход должен быть обычным файлом\n");
        close(fd);
        return -1;
    }
    size_t used = 0;
    while (used < sizeof(buffer) - 1)
    {
        ssize_t count = read(fd, buffer + used, sizeof(buffer) - 1 - used);
        if (count < 0 && errno == EINTR)
        {
            continue;
        }
        if (count < 0)
        {
            perror("Чтение входного файла");
            close(fd);
            return -1;
        }
        if (count == 0)
        {
            break;
        }
        used += (size_t)count;
    }
    if (close(fd) != 0 || used == sizeof(buffer) - 1 || memchr(buffer, '\0', used))
    {
        dprintf(STDERR_FILENO, "Некорректный размер или содержимое файла\n");
        return -1;
    }
    buffer[used] = '\0';
    char *text = buffer;
    if (read_int(&text, 0, BUYERS, &shop->count) ||
        read_int(&text, 0, 100000, &shop->interval) ||
        read_int(&text, 0, 100000, &shop->closing))
    {
        goto invalid;
    }
    for (int d = 0; d < DEPTS; d++)
    {
        struct Dept *dep = &shop->depts[d];
        if (read_int(&text, 1, 10000, &dep->min) ||
            read_int(&text, dep->min, 10000, &dep->max))
        {
            goto invalid;
        }
        dep->buyer = -1;
    }
    for (int i = 0; i < shop->count; i++)
    {
        struct Buyer *buyer = &shop->buyers[i];
        if (read_int(&text, 1, DEPTS, &buyer->length))
        {
            goto invalid;
        }
        for (int j = 0; j < buyer->length; j++)
        {
            if (read_int(&text, 1, DEPTS, &buyer->route[j]))
            {
                goto invalid;
            }
            buyer->route[j]--;
            for (int k = 0; k < j; k++)
            {
                if (buyer->route[k] == buyer->route[j])
                {
                    goto invalid;
                }
            }
        }
    }
    while (*text == ' ' || *text == '\t' || *text == '\r' || *text == '\n')
    {
        text++;
    }
    if (*text != '\0')
    {
        goto invalid;
    }
    return 0;

invalid:
    dprintf(STDERR_FILENO, "Некорректные данные во входном файле\n");
    return -1;
}

// Журнал нельзя открывать поверх исходного файла, в том числе через ссылку
static int open_log(const char *path, const struct stat *source)
{
    int fd = open(path, O_WRONLY | O_CREAT | O_NONBLOCK, 0644);
    if (fd < 0)
    {
        perror("Журнал");
        return -1;
    }
    struct stat target;
    if (fstat(fd, &target) != 0 || !S_ISREG(target.st_mode) ||
        (target.st_dev == source->st_dev && target.st_ino == source->st_ino) ||
        ftruncate(fd, 0) != 0)
    {
        dprintf(STDERR_FILENO, "Журнал должен быть обычным файлом, отличным от входа\n");
        close(fd);
        return -1;
    }
    return fd;
}

static int nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    return flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0 ? -1 : 0;
}

static int write_all(int fd, const char *text, size_t length)
{
    size_t used = 0;
    while (used < length)
    {
        if (fd == STDOUT_FILENO && interrupted)
        {
            return 0;
        }
        ssize_t n = write(fd, text + used, length - used);
        if (n > 0)
        {
            used += (size_t)n;
        }
        else if (n < 0 && errno == EINTR)
        {
            continue;
        }
        else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            struct pollfd p =
            {
                .fd = fd,
                .events = POLLOUT
            };
            if (poll(&p, 1, 50) < 0 && errno != EINTR)
            {
                return -1;
            }
        }
        else
        {
            return -1;
        }
    }
    return 0;
}

// Записываем событие в историю и журнал
static void event(struct Server *server, const char *format, ...)
{
    char line[LINE];
    int prefix = snprintf(line, sizeof(line), "[t=%" PRId64 "] ", server->shop.now);
    va_list args;
    va_start(args, format);
    int n = vsnprintf(line + prefix, sizeof(line) - (size_t)prefix, format, args);
    va_end(args);
    if (n < 0 || (size_t)n >= sizeof(line) - (size_t)prefix - 1)
    {
        server->shop.error = 1;
        return;
    }
    size_t length = (size_t)(prefix + n);
    line[length++] = '\n';
    line[length] = '\0';
    if (server->history_count == server->history_capacity)
    {
        if (server->history_capacity > INT_MAX / 2)
        {
            server->shop.error = 1;
            return;
        }
        int capacity = server->history_capacity ? server->history_capacity * 2 : 256;
        void *history = realloc(server->history, (size_t)capacity * LINE);
        if (!history)
        {
            server->shop.error = 1;
            return;
        }
        server->history = history;
        server->history_capacity = capacity;
    }
    memcpy(server->history[server->history_count++], line, length + 1);
    int logged = write_all(server->shop.log_fd, line, length);
    if (logged < 0 || (server->shop.trace && write_all(STDOUT_FILENO, line, length) < 0))
    {
        server->shop.error = 1;
    }
}

static int64_t milliseconds(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
    {
        return 0;
    }
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static int same_address(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
    return a->sin_addr.s_addr == b->sin_addr.s_addr && a->sin_port == b->sin_port;
}

static void send_to(struct Server *server, const struct sockaddr_in *address, const char *line)
{
    // Ошибка отправки отключённому клиенту не останавливает магазин
    if (sendto(server->socket, line, strlen(line), 0,
        (const struct sockaddr *)address, sizeof(*address)) < 0 && errno == EBADF)
    {
        server->shop.error = 1;
    }
}

static int actor_id(const struct Peer *peer)
{
    return peer->role == SELLER ? peer->number :
        peer->role == BUYER ? DEPTS + peer->number : -1;
}

static struct Peer *find_actor(struct Server *server, int actor)
{
    for (int i = 0; i < PEERS; i++)
    {
        if (server->peers[i].used && actor_id(&server->peers[i]) == actor)
        {
            return &server->peers[i];
        }
    }
    return NULL;
}

static struct Peer *find_address(struct Server *server, const struct sockaddr_in *address)
{
    for (int i = 0; i < PEERS; i++)
    {
        if (server->peers[i].used && same_address(&server->peers[i].address, address))
        {
            return &server->peers[i];
        }
    }
    return NULL;
}

static struct Peer *new_peer(struct Server *server, int watcher)
{
    int start = watcher ? DEPTS + BUYERS : 0;
    int end = watcher ? PEERS : DEPTS + BUYERS;
    for (int i = start; i < end; i++)
    {
        if (!server->peers[i].used)
        {
            return &server->peers[i];
        }
    }
    int64_t oldest = milliseconds() - 3000;
    for (int i = start; i < end; i++)
    {
        if (server->peers[i].used && server->peers[i].role == WATCHER &&
            server->peers[i].last_seen < oldest)
        {
            return &server->peers[i];
        }
    }
    return NULL;
}

static void notify_actor(struct Server *server, int actor, const char *text)
{
    struct Peer *peer = find_actor(server, actor);
    if (peer)
    {
        send_to(server, &peer->address, text);
    }
}

// Наблюдателю отправляем события по порядку и ждём подтверждения
static void replay(struct Server *server)
{
    int64_t now = milliseconds();
    for (int i = 0; i < PEERS; i++)
    {
        struct Peer *peer = &server->peers[i];
        if (!peer->used || peer->role != WATCHER || peer->bye ||
            peer->cursor >= server->history_count || now - peer->last_sent < 60)
        {
            continue;
        }
        char line[LINE + 32];
        snprintf(line, sizeof(line), "EVENT %d %s", peer->cursor + 1,
            server->history[peer->cursor]);
        send_to(server, &peer->address, line);
        peer->last_sent = now;
    }
}

// При возвращении участника его незавершённое задание отправляется снова
static void register_peer(struct Server *server, const struct sockaddr_in *from,
    const char *line)
{
    if (!strcmp(line, "WATCH"))
    {
        struct Peer *peer = find_address(server, from);
        if (!peer)
        {
            peer = new_peer(server, 1);
            if (!peer)
            {
                send_to(server, from, "ERROR no_slots");
                return;
            }
            memset(peer, 0, sizeof(*peer));
            peer->used = 1;
            peer->role = WATCHER;
            peer->address = *from;
        }
        if (peer->role == WATCHER)
        {
            peer->last_seen = milliseconds();
            send_to(server, from, "WELCOME WATCH");
        }
        return;
    }

    char role[16];
    int id, end = 0;
    if (sscanf(line, "HELLO %15s %d%n", role, &id, &end) != 2 || !end || line[end])
    {
        send_to(server, from, "ERROR wrong_handshake");
        return;
    }
    enum PeerRole wanted;
    if (!strcmp(role, "seller") && id >= 1 && id <= DEPTS)
    {
        wanted = SELLER;
    }
    else if (!strcmp(role, "buyer") && id >= 1 && id <= server->shop.count)
    {
        wanted = BUYER;
    }
    else
    {
        send_to(server, from, "ERROR wrong_role");
        return;
    }
    int actor = wanted == SELLER ? id - 1 : DEPTS + id - 1;
    struct Peer *peer = find_actor(server, actor);
    if (!peer)
    {
        peer = new_peer(server, 0);
        if (!peer)
        {
            send_to(server, from, "ERROR no_slots");
            return;
        }
        memset(peer, 0, sizeof(*peer));
        peer->used = 1;
        peer->role = wanted;
        peer->number = id - 1;
        event(server, "Подключение: %s=%d", wanted == BUYER ? "покупатель" : "продавец", id);
    }
    peer->address = *from;
    peer->last_seen = milliseconds();
    char answer[128];
    if (wanted == SELLER)
    {
        snprintf(answer, sizeof(answer), "WELCOME SELLER %d", id);
    }
    else
    {
        struct Buyer *buyer = &server->shop.buyers[id - 1];
        snprintf(answer, sizeof(answer), "WELCOME BUYER %d %d %d %d %d %d",
            id, buyer->length, buyer->route[0] + 1, buyer->route[1] + 1,
            buyer->route[2] + 1, buyer->position);
    }
    send_to(server, from, answer);
    if (server->task.actor == actor && !server->task.done)
    {
        send_to(server, from, server->task.text);
        server->task.last_sent = milliseconds();
    }
}

static void incoming(struct Server *server, const struct sockaddr_in *from, const char *line)
{
    if (!strncmp(line, "HELLO ", 6) || !strcmp(line, "WATCH"))
    {
        register_peer(server, from, line);
        return;
    }
    struct Peer *peer = find_address(server, from);
    if (!peer)
    {
        return;
    }
    peer->last_seen = milliseconds();
    if (!strcmp(line, "PING"))
    {
        send_to(server, from, "PONG");
    }
    else if (!strcmp(line, "BYE"))
    {
        peer->bye = 1;
    }
    else if (peer->role == WATCHER)
    {
        int seq, end = 0;
        if (sscanf(line, "ACK %d%n", &seq, &end) == 1 && end && !line[end] &&
            seq == peer->cursor + 1)
        {
            peer->cursor++;
            peer->last_sent = 0;
        }
    }
    else
    {
        unsigned int id;
        int result, end = 0;
        if (sscanf(line, "RESULT %u %d%n", &id, &result, &end) == 2 &&
            end && !line[end] && !server->task.done &&
            server->task.actor == actor_id(peer) && server->task.id == id &&
            result >= 0 && result <= 10000)
        {
            server->task.result = result;
            server->task.done = 1;
        }
    }
}

// poll позволяет принимать ответы и новых клиентов, пока модель ждёт
static void pump(struct Server *server, int timeout)
{
    replay(server);
    struct pollfd descriptor =
    {
        .fd = server->socket,
        .events = POLLIN
    };
    int ready = poll(&descriptor, 1, timeout);
    if (ready < 0)
    {
        if (errno != EINTR)
        {
            server->shop.error = 1;
        }
        return;
    }
    if (ready == 0)
    {
        return;
    }
    while (1)
    {
        char data[512];
        struct sockaddr_in from;
        socklen_t length = sizeof(from);
        ssize_t size = recvfrom(server->socket, data, sizeof(data) - 1, 0,
            (struct sockaddr *)&from, &length);
        if (size < 0)
        {
            if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)
            {
                server->shop.error = 1;
            }
            break;
        }
        data[size] = '\0';
        if (!memchr(data, '\0', (size_t)size))
        {
            incoming(server, &from, data);
        }
    }
    replay(server);
}

// Моделирование начинается после регистрации всех продавцов и покупателей
static int wait_actors(struct Server *server)
{
    while (!interrupted && !server->shop.error)
    {
        int ready = 1;
        for (int i = 0; i < DEPTS + server->shop.count; i++)
        {
            if (!find_actor(server, i))
            {
                ready = 0;
                break;
            }
        }
        if (ready)
        {
            return 0;
        }
        pump(server, 30);
    }
    return -1;
}

// Повторное получение задания не создаёт вторую покупку
static int ask(struct Server *server, int actor, const char *format, ...)
{
    struct Task *task = &server->task;
    task->id = ++server->next_id;
    int prefix = snprintf(task->text, sizeof(task->text), "TASK %u ", task->id);
    va_list args;
    va_start(args, format);
    int n = vsnprintf(task->text + prefix, sizeof(task->text) - (size_t)prefix, format, args);
    va_end(args);
    if (n < 0 || (size_t)n >= sizeof(task->text) - (size_t)prefix)
    {
        server->shop.error = 1;
        return -1;
    }
    task->actor = actor;
    task->done = 0;
    task->last_sent = 0;
    while (!interrupted && !server->shop.error && !task->done)
    {
        if (milliseconds() - task->last_sent >= 100)
        {
            notify_actor(server, actor, task->text);
            task->last_sent = milliseconds();
        }
        pump(server, 30);
    }
    task->actor = -1;
    return task->done ? task->result : -1;
}

static void enqueue(struct Server *server, int who, int department)
{
    struct Shop *s = &server->shop;
    struct Dept *dep = &s->depts[department];
    event(server, "Переход: покупатель=%d отдел=%d", who + 1, department + 1);
    if (dep->buyer >= 0 || dep->head < dep->tail)
    {
        event(server, "Очередь: покупатель=%d отдел=%d позиция=%d",
            who + 1, department + 1, dep->tail - dep->head + 1);
    }
    dep->queue[dep->tail++] = who;
    s->buyers[who].state = WAITING;
}

static void close_entrance(struct Server *server)
{
    struct Shop *s = &server->shop;
    s->closed = 1;
    event(server, "Вход закрыт");
    for (int i = 0; i < s->count; i++)
    {
        if (s->buyers[i].state == FUTURE)
        {
            s->buyers[i].state = REJECTED;
            event(server, "Отказ: покупатель=%d причина=вход_закрыт плановое_прибытие=%" PRId64,
                i + 1, (int64_t)i * s->interval);
            notify_actor(server, DEPTS + i, "INFO Вход закрыт, покупатель не допущен\n");
        }
    }
}

static int finish_sales(struct Server *server)
{
    struct Shop *s = &server->shop;
    for (int d = 0; d < DEPTS; d++)
    {
        struct Dept *dep = &s->depts[d];
        if (dep->buyer < 0 || dep->finish != s->now)
        {
            continue;
        }
        int who = dep->buyer;
        event(server, "Конец: покупатель=%d отдел=%d", who + 1, d + 1);
        notify_actor(server, d, "INFO Обслуживание завершено\n");
        notify_actor(server, DEPTS + who, "INFO Покупка завершена\n");
        dep->buyer = -1;
        dep->purchases++;
        struct Buyer *buyer = &s->buyers[who];
        buyer->position++;
        if (buyer->position == buyer->length)
        {
            buyer->state = LEFT;
            event(server, "Выход: покупатель=%d план=выполнен", who + 1);
            notify_actor(server, DEPTS + who, "INFO Маршрут выполнен\n");
        }
        else
        {
            buyer->state = READY;
            int next = ask(server, DEPTS + who, "BUY %d", buyer->position);
            if (next != buyer->route[buyer->position] + 1)
            {
                return -1;
            }
            enqueue(server, who, next - 1);
        }
    }
    return 0;
}

static int arrivals(struct Server *server)
{
    struct Shop *s = &server->shop;
    for (int i = 0; i < s->count; i++)
    {
        struct Buyer *buyer = &s->buyers[i];
        if (buyer->state != FUTURE || (int64_t)i * s->interval != s->now)
        {
            continue;
        }
        int department = ask(server, DEPTS + i, "BUY 0");
        if (department != buyer->route[0] + 1)
        {
            return -1;
        }
        char plan[16] = "";
        size_t used = 0;
        for (int j = 0; j < buyer->length; j++)
        {
            int n = snprintf(plan + used, sizeof(plan) - used, "%s%d",
                j ? "->" : "", buyer->route[j] + 1);
            if (n < 0 || (size_t)n >= sizeof(plan) - used)
            {
                return -1;
            }
            used += (size_t)n;
        }
        event(server, "Вход: покупатель=%d", i + 1);
        event(server, "План: покупатель=%d отделы=%s", i + 1, plan);
        enqueue(server, i, department - 1);
    }
    return 0;
}

static int start_sales(struct Server *server)
{
    struct Shop *s = &server->shop;
    for (int d = 0; d < DEPTS; d++)
    {
        struct Dept *dep = &s->depts[d];
        if (dep->buyer >= 0 || dep->head == dep->tail)
        {
            continue;
        }
        int duration = ask(server, d, "SERVE %d %d %u %d",
            dep->min, dep->max, s->seed, dep->purchases);
        if (duration < dep->min || duration > dep->max)
        {
            return -1;
        }
        int who = dep->queue[dep->head++];
        dep->buyer = who;
        dep->finish = s->now + duration;
        s->buyers[who].state = SERVING;
        event(server, "Начало: покупатель=%d отдел=%d окончание=%" PRId64,
            who + 1, d + 1, dep->finish);
        notify_actor(server, DEPTS + who, "INFO Началось обслуживание\n");
    }
    return 0;
}

// Реальная задержка не останавливает приём новых наблюдателей
static void pause_ticks(struct Server *server, int64_t ticks)
{
    int64_t deadline = milliseconds() + ticks * server->shop.delay;
    while (!interrupted && !server->shop.error)
    {
        int64_t remaining = deadline - milliseconds();
        if (remaining <= 0)
        {
            break;
        }
        pump(server, remaining > 100 ? 100 : (int)remaining);
    }
}

// Модельное время всегда меняет только сервер
static int simulate(struct Server *server)
{
    struct Shop *s = &server->shop;
    event(server, "Запуск: отделов=3 продавцов_на_отдел=1 покупателей=%d интервал=%d закрытие=%d задержка_мс=%d seed=%u",
        s->count, s->interval, s->closing, s->delay, s->seed);
    for (int d = 0; d < DEPTS; d++)
    {
        event(server, "Параметры: отдел=%d минимум=%d максимум=%d",
            d + 1, s->depts[d].min, s->depts[d].max);
    }
    while (!interrupted && !s->error)
    {
        int64_t next = s->closed ? NEVER : s->closing;
        if (!s->closed)
        {
            for (int i = 0; i < s->count; i++)
            {
                int64_t arrival = (int64_t)i * s->interval;
                if (s->buyers[i].state == FUTURE && arrival < next)
                {
                    next = arrival;
                }
            }
        }
        for (int d = 0; d < DEPTS; d++)
        {
            struct Dept *dep = &s->depts[d];
            if (dep->buyer >= 0 && dep->finish < next)
            {
                next = dep->finish;
            }
        }
        if (next == NEVER)
        {
            break;
        }
        pause_ticks(server, next - s->now);
        if (interrupted || s->error)
        {
            break;
        }
        s->now = next;
        if (!s->closed && next == s->closing)
        {
            close_entrance(server);
        }
        if (finish_sales(server) || (!s->closed && arrivals(server)) || start_sales(server))
        {
            s->error = 1;
            break;
        }
    }
    return s->error ? -1 : 0;
}

static void summary(struct Server *server, const char *reason)
{
    struct Shop *s = &server->shop;
    int entered = 0, left = 0, rejected = 0, future = 0;
    for (int i = 0; i < s->count; i++)
    {
        enum BuyerState state = s->buyers[i].state;
        if (state == FUTURE)
        {
            future++;
        }
        else if (state == REJECTED)
        {
            rejected++;
        }
        else
        {
            entered++;
            if (state == LEFT)
            {
                left++;
            }
        }
    }
    event(server, "Итог: причина=%s", reason);
    event(server, "Покупатели: всего=%d вошли=%d вышли=%d внутри=%d не_допущены=%d ещё_не_пришли=%d",
        s->count, entered, left, entered - left, rejected, future);
    for (int d = 0; d < DEPTS; d++)
    {
        struct Dept *dep = &s->depts[d];
        event(server, "Отдел: номер=%d покупок=%d очередь=%d обслуживается=%d",
            d + 1, dep->purchases, dep->tail - dep->head, dep->buyer + 1);
    }
    for (int i = 0; i < s->count; i++)
    {
        struct Buyer *buyer = &s->buyers[i];
        if (buyer->state == WAITING || buyer->state == SERVING || buyer->state == READY)
        {
            event(server, "Остался: покупатель=%d состояние=%s отдел=%d выполнено=%d из=%d",
                i + 1, buyer->state == WAITING ? "очередь" :
                buyer->state == SERVING ? "обслуживание" : "переход",
                buyer->route[buyer->position] + 1, buyer->position, buyer->length);
        }
    }
}

static int listener(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0)
    {
        return -1;
    }
    struct sockaddr_in address =
    {
        .sin_family = AF_INET,
        .sin_port = htons((uint16_t)port)
    };
    if (inet_pton(AF_INET, ip, &address.sin_addr) != 1 ||
        bind(fd, (struct sockaddr *)&address, sizeof(address)) != 0 ||
        nonblocking(fd) != 0)
    {
        close(fd);
        return -1;
    }
    return fd;
}

// По окончании сервер отправляет STOP и дожидается истории наблюдателей
static void stop_clients(struct Server *server)
{
    int64_t deadline = milliseconds() + 4000;
    int64_t last_stop = 0;
    while (milliseconds() < deadline)
    {
        replay(server);
        int pending = 0;
        int64_t now = milliseconds();
        for (int i = 0; i < PEERS; i++)
        {
            struct Peer *peer = &server->peers[i];
            if (!peer->used || peer->bye)
            {
                continue;
            }
            if (peer->role == WATCHER && peer->cursor < server->history_count)
            {
                pending++;
            }
            else if (now - last_stop >= 100)
            {
                send_to(server, &peer->address, "STOP");
                pending++;
            }
            else
            {
                pending++;
            }
        }
        if (!pending)
        {
            break;
        }
        if (now - last_stop >= 100)
        {
            last_stop = now;
        }
        pump(server, 10);
    }
    // Если наблюдатель слишком медленный, не удерживаем остальные процессы
    for (int i = 0; i < PEERS; i++)
    {
        if (server->peers[i].used && !server->peers[i].bye)
        {
            send_to(server, &server->peers[i].address, "STOP");
        }
    }
    close(server->socket);
    server->socket = -1;
}

int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "--help"))
    {
        dprintf(STDOUT_FILENO,
            "Запуск: %s BIND_IP PORT INPUT_FILE LOG_FILE DELAY_MS SEED [--trace]\n"
            "После запуска подключите 3 продавцов и N покупателей через ./client.\n", argv[0]);
        return 0;
    }
    long port, delay, seed;
    int trace = argc == 8 && !strcmp(argv[7], "--trace");
    if ((argc != 7 && !trace) || argument(argv[2], 1, 65535, &port) ||
        argument(argv[5], 0, 1000, &delay) || argument(argv[6], 0, INT_MAX, &seed))
    {
        dprintf(STDERR_FILENO, "Запуск: ./server BIND_IP PORT INPUT LOG DELAY_MS SEED [--trace]\n");
        return 1;
    }
    struct Server *server = calloc(1, sizeof(*server));
    if (!server)
    {
        return 1;
    }
    for (int i = 0; i < PEERS; i++)
    {
        server->peers[i].used = 0;
    }
    server->socket = -1;
    server->task.actor = -1;
    server->shop.trace = trace;
    server->shop.delay = (int)delay;
    server->shop.seed = (unsigned int)seed;
    struct stat source;
    if (load_shop(argv[3], &server->shop, &source))
    {
        free(server);
        return 1;
    }
    server->shop.log_fd = open_log(argv[4], &source);
    if (server->shop.log_fd < 0)
    {
        free(server);
        return 1;
    }
    struct sigaction sa =
    {
        .sa_handler = on_signal
    };
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sa.sa_handler = SIG_IGN;
    sigaction(SIGPIPE, &sa, NULL);
    struct stat out;
    if (trace && !fstat(STDOUT_FILENO, &out) && S_ISFIFO(out.st_mode))
    {
        nonblocking(STDOUT_FILENO);
    }
    server->socket = listener(argv[1], (int)port);
    if (server->socket < 0)
    {
        perror("Запуск UDP-сервера");
        close(server->shop.log_fd);
        free(server);
        return 1;
    }
    dprintf(STDERR_FILENO, "UDP-сервер слушает %s:%ld, покупателей: %d\n",
        argv[1], port, server->shop.count);
    int error = 0;
    if (wait_actors(server) != 0 && !interrupted)
    {
        error = 1;
    }
    if (!error && !interrupted && simulate(server) != 0)
    {
        error = 1;
    }
    const char *reason = interrupted == SIGINT ? "SIGINT" :
        interrupted == SIGTERM ? "SIGTERM" : error || server->shop.error ?
        "ошибка_взаимодействия" : "завершено";
    summary(server, reason);
    dprintf(STDERR_FILENO, "Сервер завершает работу: %s\n", reason);
    stop_clients(server);
    if (close(server->shop.log_fd) != 0)
    {
        error = 1;
    }
    error |= server->shop.error;
    free(server->history);
    free(server);
    return interrupted ? 128 + interrupted : error ? 1 : 0;
}
