#include "../structs.h"

int infoSchema_openDB (struct DB *db, const char *filename, char **resolved);

void infoSchema_closeDB (struct DB *db);

int infoSchema_getFieldIndex (struct DB *db, const char *field);

char *infoSchema_getFieldName (struct DB *db, int field_index);

int infoSchema_getRecordCount (struct DB *db);

int infoSchema_getRecordValue (
    struct DB *db,
    int record_index,
    int field_index,
    char *value,
    size_t value_max_length
);
