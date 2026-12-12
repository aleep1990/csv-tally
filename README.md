# csv-tally

Count how often each value occurs in one column of a CSV file,
streaming, in JavaScript (Node 22+, standard library only, zero
dependencies).

The parser is a byte-level state machine over stream chunks. Only the
tallied column's field is ever materialised as a string — every other
field is scanned and discarded — so memory use depends on the number
of distinct values, not on the size of the file. A 64 MiB file
tallies at about **48 MiB/s** with a few megabytes of heap, where the
obvious read-it-all-and-split approach needs the whole file, every
line, and every field in memory at once.

## Usage

```console
$ csv-tally --column city observations.csv
   41203  Oslo
   38917  Bergen
   30155  Trondheim
# 1607441 rows, 12 distinct values

$ csv-tally --column 2 --top 3 --json observations.csv
{"columnIndex":2,"rows":1607441,"missing":0,"distinct":12,"top":[{"value":"Oslo","count":41203},...]}
```

Options:

| Flag | Meaning |
| --- | --- |
| `--column NAME\|INDEX` | Column to tally: a header name, or a 0-based index (required) |
| `--top N` | How many values to print (default 10) |
| `--no-header` | First row is data, not column names (`--column` must be an index) |
| `--delimiter CHAR` | Field delimiter (default `,`) |
| `--json` | Print the result as JSON |
| `FILE` | File to read; omit it or pass `-` to read standard input |

The summary line goes to stderr, so stdout stays pipe-friendly.
Exit code `0` on success, `2` on usage or I/O errors (including a
column name that is not in the header — the error lists the header).

As a library:

```js
import { tallyFile, topN } from "csv-tally";

const { counts, rows, missing } = await tallyFile("observations.csv", {
  column: "city",
});
console.log(rows, topN(counts, 5));
```

`tallyStream(source, options)` accepts any async iterable of Buffers,
so it works on network streams and decompressors, not just files.

## CSV dialect

RFC 4180 flavoured, with documented leniency:

- Fields may be double-quoted. Inside quotes, `""` is an escaped
  quote, and commas and newlines are literal data — a quoted field
  may span several physical lines.
- A quote only starts a quoted field at the very start of a field;
  quotes elsewhere are ordinary characters. Characters after a
  closing quote are kept as part of the value (`"ab"cd` tallies as
  `abcd`).
- Rows end with LF or CRLF. A final row without a trailing newline
  still counts. Completely empty lines are skipped (including before
  the header).
- No whitespace trimming: `" a"` and `"a"` are different values, and
  an empty field is a value of its own. Rows too short to contain
  the column are counted separately as `missing` and contribute no
  value.
- Input is treated as UTF-8. Scanning raw bytes is exact for UTF-8:
  multi-byte sequences never contain ASCII byte values, so commas,
  quotes and newlines are recognised correctly and values decode
  cleanly when a field completes.
- An unterminated quoted field at end of input is an error.

Chunk boundaries may fall anywhere — inside a quoted field, between
the two quotes of an escaped `""`, between CR and LF — without
changing the result. The test suite feeds the parser one byte at a
time to prove it.

## How it works

A five-state machine (`FIELD_START`, `IN_FIELD`, `IN_QUOTED`,
`QUOTE_IN_QUOTED`, `AFTER_QUOTED`) walks each chunk byte by byte.
When the current field is the tallied column (or a header field while
resolving a column name), its bytes are captured as Buffer slices —
banked at quote transitions and chunk boundaries, concatenated once
when the field ends, so escaped quotes and split fields need no
special cases. All other fields cost one comparison per byte and no
allocation. Counts live in a `Map` keyed by the decoded value.

## Benchmark

`benchmark.js` generates a 64 MiB CSV file (1,607,441 rows, 5
columns; names quoted as `"Last, First"` about half the time, so
quoted commas really occur before the tallied column), verifies both
implementations agree, and times each — median of 3 runs after a
warm-up, file reading included.

Measured with Node v24.22.1 on Linux x86_64:

| Implementation | Time (ms) | Throughput (MiB/s) | Speedup |
| --- | ---: | ---: | ---: |
| naive (`readFile` + split lines + regex field split) | 1673 | 38 | 1.00× |
| streaming byte state machine (this project) | 1350 | 48 | 1.24× |

Reproduce it with:

```console
$ node benchmark.js --size-mib 64 --runs 3
```

### Reading the numbers honestly

The speed gap is modest, and that is the honest result: the naive
version's heavy lifting (splitting) happens in V8's C++ string code,
while the streaming parser runs a JavaScript loop over every byte.
What the streaming version buys is not raw speed but the properties
the naive one cannot offer at any speed:

- **Constant memory.** The naive version holds the file text, an
  array of 1.6 million line strings, and a field array per row. The
  streaming version holds one chunk, one field, and the counts map —
  it tallies files far larger than RAM.
- **Correctness on real CSV.** Splitting on `\n` first makes quoted
  fields containing newlines unparseable, full stop. The state
  machine handles them, along with escaped quotes and CRLF, at any
  chunk boundary.

If the file comfortably fits in memory and has no embedded newlines,
the naive approach is fine and nearly as fast. For large or
untrusted input, stream.

## Limitations

- One column per pass; tallying several columns means several passes
  (or extending the capture logic, which is structured for it).
- The delimiter must be a single ASCII character other than `"`,
  CR or LF. No dialect auto-detection.
- Values are tallied as exact strings: no trimming, no case folding,
  no numeric normalisation (`1.0` and `1` are different values).

## Tests

```console
$ npm test
```

24 tests (`node:test`) covering tallying by name and by index,
quoted commas, escaped quotes, embedded newlines, CRLF, missing
trailing newline, empty lines, empty fields vs short rows, unknown
column names, empty input, unterminated quotes, lenient parsing,
custom delimiters, UTF-8 values, identical results at chunk sizes
1/2/3/7/64 bytes, and the CLI (stdin, `--json`, exit codes).

## License

MIT — see [LICENSE](LICENSE).
