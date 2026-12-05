void skipWhitespace (const char *string, size_t *index);

void skipWhitespacePtr (const char **string);

int getToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
);

int getQuotedToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
);

/**
 * Table-path token. Like getQuotedToken, and an unquoted path may also
 * contain '/'. Stops before a comment slash. '/' remains division
 * everywhere this is not used.
 * Returns 0 (unquoted), 2 (double quotes), or -1.
 */
int getPathToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
);

int getNumericToken (const char *string, size_t *index);

int getOperatorToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
);
