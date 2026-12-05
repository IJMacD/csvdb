#include <stdio.h>

#include "../structs.h"

void consumeStream (struct DB *db, FILE *stream);

int indexLines (struct DB *db, int max_lines, char quote_char);

/* line_indices is preceded by one long. An int capacity is stored there, and
 * the long keeps the index array aligned. Slots is the number of longs. */
#define LINE_INDEX_HEADER sizeof(long)

long *allocLineIndices(int slots);
long *growLineIndices(long *indices, int slots);
void freeLineIndices(long *indices);

int ends_with (const char *string, const char *search);

/**
 * Open path only if it is a regular file.
 * On some systems fopen(path, "r") succeeds for directories; those must not be
 * treated as empty CSV tables.
 */
FILE *fopen_regular (const char *path, const char *mode);
