#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>

#include "../structs.h"
#include "../fatal.h"
#include "helper.h"

void consumeStream (struct DB *db, FILE *stream) {
    // 4 KB blocks
    int block_size = 4 * 1024;

    db->data = NULL;

    int read_size = -1;
    int block_count = 0;

    int offset = 0;

    do {
        block_count++;

        if (db->data == NULL) {
            db->data = malloc(block_size);
        } else {
            void * ptr = realloc(db->data, block_size * block_count);

            if (ptr == NULL) {
                fprintf(stderr, "Unable to assign memory");
                csvdb_fatal(-1);
            }

            db->data = ptr;
        }

        read_size = fread(db->data + offset, 1, block_size, stream);

        offset += read_size;
    } while (read_size > 0);

    // Add null terminator to end of stream.
    // Necessary when more than one query is executed in same process.
    db->data[offset] = '\0';
}

long *allocLineIndices(int slots)
{
    if (slots < 1)
    {
        slots = 1;
    }

    size_t bytes = LINE_INDEX_HEADER + (size_t)slots * sizeof(long);
    char *block = malloc(bytes);
    if (block == NULL)
    {
        return NULL;
    }

    memset(block, 0, LINE_INDEX_HEADER);
    *(int *)block = slots;
    return (long *)(block + LINE_INDEX_HEADER);
}

long *growLineIndices(long *indices, int slots)
{
    if (slots < 1)
    {
        slots = 1;
    }

    char *block = (char *)indices - LINE_INDEX_HEADER;
    size_t bytes = LINE_INDEX_HEADER + (size_t)slots * sizeof(long);
    char *grown = realloc(block, bytes);
    if (grown == NULL)
    {
        return NULL;
    }

    *(int *)grown = slots;
    return (long *)(grown + LINE_INDEX_HEADER);
}

void freeLineIndices(long *indices)
{
    if (indices == NULL)
    {
        return;
    }

    free((char *)indices - LINE_INDEX_HEADER);
}

int indexLines (struct DB *db, int max_lines, char quote_char) {
    int count = 0;
    size_t i = 0;

    // max_size is current size of allocation
    // max_size is stored at start of allocation
    int *max_size = NULL;

    if (db->line_indices == NULL) {
        /* One extra slot for the end-of-file offset past the last row. */
        db->line_indices = allocLineIndices(32 + 1);
        if (db->line_indices == NULL) {
            fprintf(stderr, "Unable to allocate memory for line_indices\n");
            csvdb_fatal(-1);
        }
        max_size = (int *)((char *)db->line_indices - LINE_INDEX_HEADER);
        *max_size = 32;
    }
    else {
        max_size = (int *)((char *)db->line_indices - LINE_INDEX_HEADER);
    }

    // Header-only / empty body: no data rows (avoid phantom row at offset 0
    // and the data[-1] read when i stays 0).
    if (db->data != NULL && db->data[0] == '\0' && db->_record_count >= -1) {
        db->line_indices[0] = 0;
        db->_record_count = 0;
        return 0;
    }

    // Check if we've already done a partial index
    if (db->_record_count < -1) {
        count = -db->_record_count - 1;

        if (max_lines <= count) {
            // We've already indexed as much as we need to
            return count;
        }

        // Jump ahead in file to avoid unnecessary repetition
        i = db->line_indices[count];
    }

    db->line_indices[count++] = i;

    int quoted = 0;

    while (db->data[i] != '\0') {
        if (db->data[i] == '\n' && !quoted){
            if (count == *max_size) {
                int new_cap = *max_size * 2;
                long *grown = growLineIndices(db->line_indices, new_cap + 1);

                if (grown == NULL) {
                    fprintf(
                        stderr,
                        "Unable to allocate memory for %d line_indices\n",
                        new_cap
                    );
                    csvdb_fatal(-1);
                }
                db->line_indices = grown;
                max_size = (int *)((char *)db->line_indices - LINE_INDEX_HEADER);
                /* Header counts rows; the extra slot is the end offset. */
                *max_size = new_cap;
            }

            db->line_indices[count++] = i + 1;

            if (max_lines > -1 && count >= max_lines) {
                count--;

                // Save count as negative number to indicate full scan has not
                // yet taken place.
                db->_record_count = -count - 1;

                return count;
            }
        }
        else if (db->data[i] == quote_char) {
            quoted = ~quoted;
        }

        i++;
    }

    if (i > 0 && db->data[i-1] == '\n') {
        count--;
    }

    // Add final count to track file size
    db->line_indices[count] = i;

    db->_record_count = count;

    return count;
}

int ends_with (const char *string, const char *search) {
    int string_len = strlen(string);
    int search_len = strlen(search);

    return strcmp(string + string_len - search_len, search) == 0;
}

FILE *fopen_regular (const char *path, const char *mode) {
    FILE *f = fopen(path, mode);
    if (f == NULL) {
        return NULL;
    }

    struct stat st;
    if (fstat(fileno(f), &st) != 0 || !S_ISREG(st.st_mode)) {
        fclose(f);
        return NULL;
    }

    return f;
}