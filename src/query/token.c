#include <string.h>
#include <ctype.h>
#include <stdlib.h>

#include "../structs.h"

static void skipToken (const char *string, size_t *index);

static void skipLine (const char * string, size_t *index);

static void skipLinePtr (const char **string);

static int isTokenChar (char c);

static int isOperatorChar (char c);

/* token_max_length is the buffer size, including room for the NUL. */
static int writeToken(
    char *token,
    int token_max_length,
    const char *src,
    int token_length)
{
    if (token_max_length <= 0 || token_length < 0 ||
        token_length >= token_max_length)
    {
        if (token_max_length > 0)
        {
            token[0] = '\0';
        }
        return -1;
    }

    memcpy(token, src, (size_t)token_length);
    token[token_length] = '\0';
    return token_length;
}

/**
 * @brief Skips spaces, newlines, tabs and SQL comments (-- and block comments)
 *
 * @param string
 * @param index
 */
void skipWhitespace (const char *string, size_t *index) {
    while (string[*index] != '\0') {
        while(isspace(string[*index])) { (*index)++; }

        if (strncmp(string + *index, "--", 2) == 0) {
            skipLine(string, index);
        } else if (string[*index] == '/' && string[*index + 1] == '*') {
            *index += 2;
            while (string[*index] != '\0' &&
                   !(string[*index] == '*' && string[*index + 1] == '/'))
            {
                (*index)++;
            }
            if (string[*index] == '*' && string[*index + 1] == '/') {
                *index += 2;
            }
        } else {
            break;
        }
    }
}

/**
 * @brief Skips spaces, newlines, tabs and SQL comments (-- and block comments)
 *
 * @param string
 * @param index
 */
void skipWhitespacePtr (const char **string) {
    while (**string != '\0') {
        while(isspace(**string)) { (*string)++; }

        if (strncmp(*string, "--", 2) == 0) {
            skipLinePtr(string);
        } else if ((*string)[0] == '/' && (*string)[1] == '*') {
            *string += 2;
            while (**string != '\0' &&
                   !((*string)[0] == '*' && (*string)[1] == '/'))
            {
                (*string)++;
            }
            if ((*string)[0] == '*' && (*string)[1] == '/') {
                *string += 2;
            }
        } else {
            break;
        }
    }
}

static void skipToken (const char *string, size_t *index) {
    if (string[*index] == '\'') {
        // Skip open quote
        (*index)++;

        while (string[*index] != '\0') {
            if (string[*index] == '\\') {
                /* A trailing backslash has no escaped byte. Stop before
                 * reading past the terminating NUL. */
                if (string[*index + 1] == '\0') {
                    (*index)++;
                    break;
                }
                (*index) += 2;
                if (string[*index] == '\0') {
                    break;
                }
            }
            if (string[*index] == '\'') {
                // Allow double single quote escaping
                if (string[*index + 1] != '\'') {
                    break;
                }
                (*index)++;
            }
            (*index)++;
        }

        // Skip close quote
        if (string[*index] != '\0') {
            (*index)++;
        }
    }
    else if (string[*index] == '"') {
        // Skip open quote
        (*index)++;

        while (string[*index] != '\0' && string[*index] != '"') {
            (*index)++;
        }

        // Skip close quote
        if (string[*index] != '\0') {
            (*index)++;
        }
    }
    else {
        while (isTokenChar(string[*index])) {
            (*index)++;
        }
    }
}

static void skipLine (const char *string, size_t *index) {
    while (string[*index] != '\n' && string[*index] != '\0') {
        (*index)++;
    }
    if (string[*index] == '\n') (*index)++;
}


static void skipLinePtr (const char **string) {
    while (**string != '\n' && **string != '\0') {
        (*string)++;
    }
    if (**string == '\n') (*string)++;
}

/**
 * @brief Get the next token in the stream
 *
 * @param string
 * @param index
 * @param token
 * @param token_max_length
 * @return int Length of token
 */
int getToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
) {
    skipWhitespace(string, index);

    // Check for end of string
    if (string[*index] == '\0') {
        // clear output value
        token[0] = '\0';
        return 0;
    }

    // Check for simple operators
    if (!isTokenChar(string[*index])) {
        // operators are not allowed as tokens
        token[0] = '\0';
        return -1;
    }

    int start_index = *index;

    skipToken(string, index);

    int token_length = (int)(*index - start_index);

    return writeToken(
        token,
        token_max_length,
        string + start_index,
        token_length);
}

/**
 * @brief Get the next token in the stream, optionally quoted
 *
 * @param string
 * @param index
 * @param token
 * @param token_max_length
 * @return int 0 means no quotes, 2 means double quotes
 */
int getQuotedToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
) {
    skipWhitespace(string, index);

    if (string[*index] == '\0') {
        return -1;
    }

    int quoted_flag = (string[*index] == '"' ? 2 : 0);

    int start_index = *index;

    if (quoted_flag) {
        start_index++;
    }

    skipToken(string, index);

    int token_length = (int)(*index - start_index);

    /* A quoted token includes its closing quote only when skipToken found one.
     * An unclosed '"' used to subtract one from a zero length and memcpy a
     * size of (size_t)-1. */
    if (quoted_flag) {
        if (token_length <= 0 || string[*index - 1] != '"') {
            token[0] = '\0';
            return -1;
        }
        token_length--;
    }

    if (writeToken(
            token,
            token_max_length,
            string + start_index,
            token_length) < 0)
    {
        return -1;
    }

    return quoted_flag;
}

int getPathToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
) {
    skipWhitespace(string, index);

    if (string[*index] == '\0') {
        token[0] = '\0';
        return -1;
    }

    if (string[*index] == '"') {
        return getQuotedToken(string, index, token, token_max_length);
    }

    int start_index = *index;

    while (string[*index] != '\0') {
        char c = string[*index];

        /* Leave block comments for skipWhitespace. */
        if (c == '/' && string[*index + 1] == '*') {
            break;
        }

        if (c == '/' || isTokenChar(c)) {
            (*index)++;
            continue;
        }

        break;
    }

    int token_length = (int)(*index - start_index);

    if (token_length == 0 ||
        writeToken(
            token,
            token_max_length,
            string + start_index,
            token_length) < 0)
    {
        token[0] = '\0';
        return -1;
    }

    return 0;
}

int getNumericToken (const char *string, size_t *index) {
    char val[32];
    if (getToken(string, index, val, (int)sizeof val) < 0) {
        return -1;
    }
    return (int)atol(val);
}

/**
 * @brief Get an operator token from the stream
 *
 * @param string
 * @param index
 * @param token
 * @param token_max_length
 * @return int Length of token
 */
int getOperatorToken (
    const char *string,
    size_t *index,
    char *token,
    int token_max_length
) {
    skipWhitespace(string, index);

    // End of string
    if (string[*index] == '\0') {
        // clear output value
        token[0] = '\0';
        return -1;
    }
    int start_index = *index;

    while (isOperatorChar(string[*index])) {
        (*index)++;
    }

    int token_length = *index - start_index;

    if (token_length == 0) {
        // We didn't get a pure operator but perhaps we'll have a wordy one
        // e.g. BETWEEN, AND, OR, IN

        skipToken(string, index);

        token_length = *index - start_index;
    }

    return writeToken(
        token,
        token_max_length,
        string + start_index,
        token_length);
}

static int isTokenChar (char c) {
    return !iscntrl(c)
        && c != ' '
        && c != ','
        && c != '('
        && c != ')'
        && c != '|'
        && c != '='
        && c != '!'
        && c != '>'
        && c != '<'
        && c != '+'
        && c != '-'
        && c != '*'
        && c != '/'
        && c != '%'
        && c != ';';
}

/**
 * @brief Operator could be =, !=, >, <, >=, IS, LIKE etc.
 *
 * @param c
 * @return int
 */
static int isOperatorChar (char c) {
    return c == '|'
        || c == '='
        || c == '!'
        || c == '>'
        || c == '<'
        || c == '+'
        || c == '-'
        || c == '*'
        || c == '/'
        || c == '%';
}