#ifndef SHARDPG_READ_PROBE_H
#define SHARDPG_READ_PROBE_H

#include "libpq-fe.h"
#include "miscadmin.h"
#include "utils/timestamp.h"

#include <poll.h>

/* Private, one-statement observation on a separate libpq connection. The
 * caller selects and authenticates the endpoint and supplies the fixed SQL.
 * A result becomes available only after the independent transaction ends. */
typedef struct ReadProbe
{
    PGconn     *conn;
    const char *sql;
    short       events;
    bool        sent;
    bool        done;
    bool        valid;
    bool        saw_row;
    char        value[32];
} ReadProbe;

static inline void
ReadProbeStart(ReadProbe *probe, PGconn *conn, const char *sql)
{
    probe->conn = conn;
    probe->sql = sql;
    probe->events = POLLOUT;
    probe->done = conn == NULL || PQstatus(conn) == CONNECTION_BAD;
}

static inline void
ReadProbeAdvance(ReadProbe *probe)
{
    PGconn *conn = probe->conn;
    int flush;

    if (!probe->sent)
    {
        switch (PQconnectPoll(conn))
        {
            case PGRES_POLLING_READING:
                probe->events = POLLIN;
                return;
            case PGRES_POLLING_WRITING:
            case PGRES_POLLING_ACTIVE:
                probe->events = POLLOUT;
                return;
            case PGRES_POLLING_OK:
                break;
            case PGRES_POLLING_FAILED:
                probe->done = true;
                return;
        }
        if (PQsetnonblocking(conn, 1) != 0 || !PQsendQuery(conn, probe->sql))
        {
            probe->done = true;
            return;
        }
        probe->sent = true;
    }
    flush = PQflush(conn);
    if (flush > 0)
    {
        probe->events = POLLOUT;
        return;
    }
    if (flush < 0 || !PQconsumeInput(conn))
    {
        probe->done = true;
        return;
    }
    probe->events = POLLIN;
    while (!PQisBusy(conn))
    {
        PGresult *result = PQgetResult(conn);
        bool single;

        if (result == NULL)
        {
            probe->done = true;
            probe->valid = probe->saw_row && PQstatus(conn) == CONNECTION_OK &&
                PQtransactionStatus(conn) == PQTRANS_IDLE;
            return;
        }
        single = !probe->saw_row && PQresultStatus(result) == PGRES_TUPLES_OK &&
            PQntuples(result) == 1 && PQnfields(result) == 1 &&
            !PQgetisnull(result, 0, 0) &&
            PQgetlength(result, 0, 0) < sizeof(probe->value);
        if (single)
        {
            strlcpy(probe->value, PQgetvalue(result, 0, 0), sizeof(probe->value));
            probe->saw_row = true;
        }
        PQclear(result);
        if (!single)
        {
            probe->done = true;
            return;
        }
    }
}

#define READ_PROBE_WAVE 4

/* Short waits leave room for cancellation and a timed hedge. Socket
 * membership is rebuilt each iteration because libpq may replace a socket
 * during connection establishment. */
static inline void
ReadProbePoll(ReadProbe *probes, int count, TimestampTz deadline)
{
    struct pollfd sockets[READ_PROBE_WAVE];
    int mapping[READ_PROBE_WAVE];
    int active = 0;
    long remaining = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);

    Assert(count <= READ_PROBE_WAVE);
    CHECK_FOR_INTERRUPTS();
    if (remaining <= 0)
        return;
    for (int i = 0; i < count; i++)
    {
        int fd;

        if (probes[i].done)
            continue;
        fd = PQsocket(probes[i].conn);
        if (fd < 0)
        {
            probes[i].done = true;
            continue;
        }
        mapping[active] = i;
        sockets[active++] = (struct pollfd) {.fd = fd, .events = probes[i].events};
    }
    if (active > 0 && poll(sockets, active, Min(remaining, 25)) > 0)
        for (int i = 0; i < active; i++)
            if (sockets[i].revents)
                ReadProbeAdvance(&probes[mapping[i]]);
    CHECK_FOR_INTERRUPTS();
}

static inline void
ReadProbeClose(ReadProbe *probe)
{
    if (probe->conn != NULL)
        PQfinish(probe->conn);
    probe->conn = NULL;
}

#endif
