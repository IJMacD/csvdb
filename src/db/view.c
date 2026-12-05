#include <stdio.h>
#include <string.h>
#include <stdlib.h>

#include "../structs.h"
#include "../query/select.h"
#include "csv-mem.h"

/**
 * @brief
 *
 * @param db
 * @param filename
 * @return int 0 on success; -1 on failure
 */
int view_openDB(struct DB *db, const char *filename, char **resolved)
{
    char filename_buffer[FILENAME_MAX];
    FILE *f;

    size_t len = strlen(filename);
    if (len > 4 && strcmp(filename + len - 4, ".sql") == 0)
    {
        f = fopen(filename, "r");

        if (f && resolved != NULL)
        {
            *resolved = realpath(filename, *resolved);
        }
    }
    else
    {
        int n = snprintf(
            filename_buffer,
            sizeof(filename_buffer),
            "%s.sql",
            filename);
        if (n < 0 || (size_t)n >= sizeof(filename_buffer))
        {
            return -1;
        }
        f = fopen(filename_buffer, "r");

        if (f && resolved != NULL)
        {
            *resolved = realpath(filename_buffer, *resolved);
        }
    }

    if (f == NULL)
    {
        return -1;
    }

    if (fseek(f, 0, SEEK_END) != 0)
    {
        fclose(f);
        return -1;
    }
    long size = ftell(f);
    if (size < 0 || fseek(f, 0, SEEK_SET) != 0)
    {
        fclose(f);
        return -1;
    }

    char *query = malloc((size_t)size + 1);
    if (query == NULL)
    {
        fclose(f);
        fprintf(stderr, "Out of memory\n");
        return -1;
    }

    size_t count = fread(query, 1, (size_t)size, f);
    fclose(f);
    query[count] = '\0';

    if (count == 0)
    {
        free(query);
        fprintf(stderr, "File '%s' was empty\n", filename);
        return -1;
    }

    int result = select_subquery_mem(query, db, NULL);
    free(query);
    if (result < 0)
    {
        return -1;
    }

    return result;
}
