// csv-tally — count how often each value occurs in one CSV column,
// streaming, so memory use depends on the number of distinct values,
// not on the size of the file.
//
// The parser is a byte-level state machine over Buffer chunks:
//
//   - Only the target column's field is ever materialised as a string.
//     Every other field is scanned byte by byte and discarded, so a
//     20-column file costs barely more than a 1-column file.
//   - Chunk boundaries can fall anywhere — inside a quoted field,
//     between the two quotes of an escaped "", or between CR and LF —
//     without changing the result. The test suite feeds the parser one
//     byte at a time to prove it.
//   - Scanning raw bytes is exact for UTF-8 input: multi-byte UTF-8
//     sequences never contain ASCII byte values, so commas, quotes and
//     newlines are recognised correctly and field values decode
//     cleanly at the end.
//
// CSV dialect (RFC 4180 flavoured, see README for details):
//   - Fields may be double-quoted; inside quotes, "" is an escaped
//     quote and commas/newlines are literal data.
//   - A quote only starts a quoted field at the very start of a field;
//     quotes elsewhere are ordinary characters. Characters after a
//     closing quote are kept as part of the value (lenient parsing).
//   - Rows end with LF or CRLF. A final row without a trailing
//     newline still counts. Completely empty lines are skipped.
//   - No whitespace trimming: " a" and "a" are different values.

import { createReadStream } from "node:fs";

const QUOTE = 0x22; // "
const LF = 0x0a; // \n
const CR = 0x0d; // \r
const QUOTE_BUFFER = Buffer.from('"');

// Parser states.
const FIELD_START = 0; // at the first byte of a field
const IN_FIELD = 1; // inside an unquoted field
const IN_QUOTED = 2; // inside a quoted field
const QUOTE_IN_QUOTED = 3; // just saw a quote inside a quoted field
const AFTER_QUOTED = 4; // quoted field closed; expect delimiter/EOL

/**
 * Tally the values of one column from an async iterable of Buffers
 * (for example an fs.ReadStream).
 *
 * @param {AsyncIterable<Buffer>} source
 * @param {object} options
 * @param {string|number} options.column Column to tally: a header
 *   name (requires `header: true`, the default) or a 0-based index.
 * @param {boolean} [options.header=true] First row holds column
 *   names and is not tallied.
 * @param {string} [options.delimiter=","] Single-character delimiter.
 * @returns {Promise<{counts: Map<string, number>, rows: number,
 *   missing: number, columnIndex: number}>}
 *   `rows` is the number of data rows seen; `missing` counts rows too
 *   short to contain the column (they contribute no value).
 */
export async function tallyStream(source, options) {
  const { column, header = true, delimiter = "," } = options ?? {};
  if (column === undefined) throw new TypeError("options.column is required");
  if (typeof delimiter !== "string" || delimiter.length !== 1) {
    throw new TypeError("options.delimiter must be a single character");
  }
  const delim = delimiter.charCodeAt(0);
  if (delim === QUOTE || delim === LF || delim === CR || delim > 127) {
    throw new TypeError('options.delimiter must be an ASCII character other than " \\r \\n');
  }
  const byName = typeof column === "string";
  if (byName && !header) {
    throw new TypeError("a column name requires header: true");
  }
  if (!byName && (!Number.isInteger(column) || column < 0)) {
    throw new TypeError("a numeric column must be a non-negative integer index");
  }

  let columnIndex = byName ? -1 : column;
  let headerPending = header;
  // While resolving a column name, every header field is captured.
  let headerFields = headerPending && byName ? [] : null;

  const counts = new Map();
  let rows = 0;
  let missing = 0;

  // Current-row / current-field bookkeeping.
  let state = FIELD_START;
  let fieldIndex = 0;
  let rowHasData = false; // any byte or delimiter seen on this row
  let rowValue = undefined; // target field of the current row, once read

  // Capture state for the field being materialised (only ever the
  // target column, or each header field while resolving a name).
  // `capture` holds banked Buffer slices; `captureFrom` is the offset
  // in the current chunk where the not-yet-banked part begins, or -1
  // when capture is paused (e.g. while a quote's role is undecided).
  let capture = null;
  let captureFrom = -1;

  const wantsCapture = () => headerFields !== null || fieldIndex === columnIndex;

  const bankSlice = (chunk, endExclusive) => {
    if (capture !== null && captureFrom >= 0 && endExclusive > captureFrom) {
      capture.push(chunk.subarray(captureFrom, endExclusive));
    }
    captureFrom = -1;
  };

  const finishField = (chunk, endExclusive) => {
    if (capture !== null) {
      bankSlice(chunk, endExclusive);
      const value = Buffer.concat(capture).toString("utf8");
      if (headerFields !== null) headerFields.push(value);
      else rowValue = value;
      capture = null;
    }
    fieldIndex++;
    state = FIELD_START;
  };

  // Finish the current field if the row actually has one. At a row
  // boundary after a delimiter, the trailing empty field still counts
  // as a field; on a completely empty line, nothing is finished.
  const finishFieldAtRowEnd = (chunk, i) => {
    if (!rowHasData && fieldIndex === 0) return; // empty line
    if (capture === null && wantsCapture()) capture = [];
    finishField(chunk, i);
  };

  const finishRow = () => {
    if (!rowHasData && fieldIndex === 0) {
      // Completely empty line: skipped, and it does not consume the
      // header row.
      state = FIELD_START;
      return;
    }
    if (headerPending) {
      headerPending = false;
      if (byName) {
        columnIndex = headerFields.indexOf(column);
        if (columnIndex === -1) {
          throw new Error(
            `column not found in header: ${JSON.stringify(column)} ` +
              `(header has: ${headerFields.map((h) => JSON.stringify(h)).join(", ")})`,
          );
        }
        headerFields = null;
      }
    } else if (rowHasData || fieldIndex > 0) {
      rows++;
      if (rowValue === undefined) {
        missing++;
      } else {
        counts.set(rowValue, (counts.get(rowValue) ?? 0) + 1);
      }
    }
    fieldIndex = 0;
    rowHasData = false;
    rowValue = undefined;
    state = FIELD_START;
  };

  for await (const chunk of source) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    // A capture left open at the end of the previous chunk resumes at
    // offset 0 here (bankSlice at chunk end sets captureFrom = -2).
    if (captureFrom === -2) captureFrom = 0;

    for (let i = 0; i < buf.length; i++) {
      const byte = buf[i];

      switch (state) {
        case FIELD_START:
          if (byte === QUOTE) {
            rowHasData = true;
            state = IN_QUOTED;
            if (wantsCapture()) {
              capture = [];
              captureFrom = i + 1; // content starts after the quote
            }
          } else if (byte === delim) {
            rowHasData = true;
            if (wantsCapture()) capture = [];
            finishField(buf, i); // empty field
          } else if (byte === LF || byte === CR) {
            finishFieldAtRowEnd(buf, i);
            finishRow();
          } else {
            rowHasData = true;
            state = IN_FIELD;
            if (wantsCapture()) {
              capture = [];
              captureFrom = i;
            }
          }
          break;

        case IN_FIELD:
          if (byte === delim) {
            finishField(buf, i);
          } else if (byte === LF || byte === CR) {
            finishField(buf, i);
            finishRow();
          }
          // Any other byte (including a quote) is field content.
          break;

        case IN_QUOTED:
          if (byte === QUOTE) {
            // Bank the content before this quote; whether the quote
            // is an escape or the closing quote is decided by the
            // next byte, which may be in the next chunk.
            bankSlice(buf, i);
            state = QUOTE_IN_QUOTED;
          }
          // Everything else, commas and newlines included, is data.
          break;

        case QUOTE_IN_QUOTED:
          if (byte === QUOTE) {
            // Escaped quote: contributes one literal quote.
            if (capture !== null) capture.push(QUOTE_BUFFER);
            captureFrom = capture !== null ? i + 1 : -1;
            state = IN_QUOTED;
          } else if (byte === delim) {
            finishField(buf, i); // the held quote was the closing one
          } else if (byte === LF || byte === CR) {
            finishField(buf, i);
            finishRow();
          } else {
            // Characters after the closing quote are kept as part of
            // the value (lenient parsing).
            captureFrom = capture !== null ? i : -1;
            state = AFTER_QUOTED;
          }
          break;

        case AFTER_QUOTED:
          if (byte === delim) {
            finishField(buf, i);
          } else if (byte === LF || byte === CR) {
            finishField(buf, i);
            finishRow();
          }
          break;
      }
    }

    // Chunk ended mid-capture: bank what we have and resume at the
    // start of the next chunk.
    if (capture !== null && captureFrom >= 0) {
      bankSlice(buf, buf.length);
      captureFrom = -2;
    }
  }

  // End of input.
  if (state === IN_QUOTED) {
    throw new Error("unterminated quoted field at end of input");
  }
  if (rowHasData || fieldIndex > 0) {
    // A trailing row with no final newline. In QUOTE_IN_QUOTED the
    // held quote was the closing quote; either way the captured
    // slices are already complete.
    if (capture === null && wantsCapture()) capture = [];
    finishField(EMPTY, 0);
    finishRow();
  } else if (headerPending && byName) {
    throw new Error("empty input: no header row to resolve the column name");
  }

  return { counts, rows, missing, columnIndex };
}

const EMPTY = Buffer.alloc(0);

/**
 * Tally one column of a CSV file. See tallyStream for options.
 * `options.chunkSize` controls the read chunk size (default 1 MiB).
 */
export async function tallyFile(path, options = {}) {
  const { chunkSize = 1024 * 1024, ...rest } = options;
  const stream = createReadStream(path, { highWaterMark: chunkSize });
  return tallyStream(stream, rest);
}

/**
 * The `n` most frequent values, most frequent first. Ties break by
 * value, ascending, so output is deterministic.
 */
export function topN(counts, n) {
  return [...counts.entries()]
    .sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0))
    .slice(0, n);
}
