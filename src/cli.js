#!/usr/bin/env node
// Command-line front end for csv-tally.
//
//   csv-tally --column NAME|INDEX [options] [FILE]
//
// Streams FILE (or standard input when FILE is omitted or "-") and
// prints the most frequent values in the chosen column.

import { tallyFile, tallyStream, topN } from "./tally.js";

const USAGE = `Usage: csv-tally --column NAME|INDEX [options] [FILE]

Count how often each value occurs in one CSV column and print the
most frequent values. Reads standard input when FILE is omitted or "-".

Options:
  --column NAME|INDEX  Column to tally: a header name, or a 0-based index
  --top N              How many values to print (default 10)
  --no-header          First row is data, not column names
                       (then --column must be an index)
  --delimiter CHAR     Field delimiter (default ",")
  --json               Print the result as JSON
  -h, --help           Show this help

Exit codes: 0 = success, 2 = usage or I/O error.
`;

function parseArgs(argv) {
  const options = { top: 10, header: true, delimiter: ",", json: false };
  let file = null;
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--column") {
      const value = argv[++i];
      if (value === undefined) throw new Error("--column needs a value");
      options.column = /^\d+$/.test(value) ? Number(value) : value;
    } else if (arg === "--top") {
      const value = Number(argv[++i]);
      if (!Number.isInteger(value) || value < 0) {
        throw new Error("--top needs a non-negative integer");
      }
      options.top = value;
    } else if (arg === "--no-header") options.header = false;
    else if (arg === "--delimiter") {
      const value = argv[++i];
      if (value === undefined || value.length !== 1) {
        throw new Error("--delimiter needs a single character");
      }
      options.delimiter = value;
    } else if (arg === "--json") options.json = true;
    else if (arg === "-h" || arg === "--help") options.help = true;
    else if (arg === "-") {
      if (file !== null) throw new Error("more than one input given");
      file = "-";
    } else if (arg.startsWith("-")) {
      throw new Error(`unknown option: ${arg}`);
    } else {
      if (file !== null) throw new Error("more than one input given");
      file = arg;
    }
  }
  if (!options.help && options.column === undefined) {
    throw new Error("--column is required");
  }
  return { options, file };
}

async function main() {
  let parsed;
  try {
    parsed = parseArgs(process.argv.slice(2));
  } catch (err) {
    process.stderr.write(`csv-tally: ${err.message}\n\n${USAGE}`);
    process.exitCode = 2;
    return;
  }
  if (parsed.options.help) {
    process.stdout.write(USAGE);
    return;
  }

  const { top, json, ...tallyOptions } = parsed.options;
  let result;
  try {
    result =
      parsed.file !== null && parsed.file !== "-"
        ? await tallyFile(parsed.file, tallyOptions)
        : await tallyStream(process.stdin, tallyOptions);
  } catch (err) {
    process.stderr.write(`csv-tally: ${err.message}\n`);
    process.exitCode = 2;
    return;
  }

  const entries = topN(result.counts, top);
  if (json) {
    process.stdout.write(
      JSON.stringify({
        columnIndex: result.columnIndex,
        rows: result.rows,
        missing: result.missing,
        distinct: result.counts.size,
        top: entries.map(([value, count]) => ({ value, count })),
      }) + "\n",
    );
    return;
  }

  for (const [value, count] of entries) {
    process.stdout.write(`${String(count).padStart(8)}  ${value}\n`);
  }
  const shown = entries.length;
  process.stderr.write(
    `# ${result.rows} rows, ${result.counts.size} distinct values` +
      (result.missing > 0 ? `, ${result.missing} rows missing the column` : "") +
      (shown < result.counts.size ? `, showing top ${shown}` : "") +
      "\n",
  );
}

await main();
