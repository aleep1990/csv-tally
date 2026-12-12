// Benchmark: naive read-whole-file implementation vs the streaming
// parser in src/tally.js, on a generated CSV file.
//
//   node benchmark.js [--size-mib 64] [--runs 3]
//
// The naive version reads the entire file into memory, splits it into
// lines, and splits each line into fields with the classic
// quote-aware regular expression. It is correct for this dataset
// (quoted commas yes, embedded newlines no — line splitting cannot
// handle those), and both results are verified to agree.
//
// The streaming version reads the file in 1 MiB chunks and only ever
// materialises the tallied column.

import { readFile, writeFile, unlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { tallyFile } from "./src/tally.js";

function tallyNaive(text, columnIndex) {
  const counts = new Map();
  const lines = text.split("\n");
  // Split on commas that are not inside double quotes.
  const fieldSplit = /,(?=(?:[^"]*"[^"]*")*[^"]*$)/;
  for (let i = 1; i < lines.length; i++) {
    const line = lines[i];
    if (line === "") continue;
    const fields = line.split(fieldSplit);
    let value = fields[columnIndex];
    if (value === undefined) continue;
    if (value.startsWith('"') && value.endsWith('"')) {
      value = value.slice(1, -1).replaceAll('""', '"');
    }
    counts.set(value, (counts.get(value) ?? 0) + 1);
  }
  return counts;
}

// Deterministic pseudo-random generator so every run benchmarks the
// exact same data.
function makeRng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

function generate(targetBytes) {
  const rng = makeRng(0x5eed);
  const cities = [
    "Oslo", "Bergen", "Trondheim", "Stavanger", "Tromsø", "Ålesund",
    "Kristiansand", "Drammen", "Fredrikstad", "Sandnes", "Bodø", "Hamar",
  ];
  const first = ["Ann", "Bob", "Cid", "Dee", "Eli", "Fay", "Gil", "Hal", "Ida", "Jon"];
  const last = ["Smith", "Doe", "Roe", "Poe", "Moe", "Lee", "Kim", "Fox", "Day", "Ray"];
  const parts = ["id,name,city,note,amount\n"];
  let size = parts[0].length;
  let id = 0;
  while (size < targetBytes) {
    id++;
    const city = cities[Math.floor(rng() * cities.length)];
    // Names are quoted "Last, First" about half the time, so quoted
    // commas really occur before the tallied column.
    const name =
      rng() < 0.5
        ? `"${last[Math.floor(rng() * last.length)]}, ${first[Math.floor(rng() * first.length)]}"`
        : `${first[Math.floor(rng() * first.length)]} ${last[Math.floor(rng() * last.length)]}`;
    const note = rng() < 0.2 ? `"paid, in full"` : "pending";
    const amount = (rng() * 1000).toFixed(2);
    const line = `${id},${name},${city},${note},${amount}\n`;
    parts.push(line);
    size += line.length;
  }
  return { text: parts.join(""), rows: id };
}

function parseArgs(argv) {
  const args = { sizeMib: 64, runs: 3 };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--size-mib") args.sizeMib = Number(argv[++i]);
    else if (argv[i] === "--runs") args.runs = Number(argv[++i]);
    else throw new Error(`unknown argument: ${argv[i]}`);
  }
  return args;
}

async function timeRuns(fn, runs) {
  await fn(); // warm up
  const times = [];
  for (let r = 0; r < runs; r++) {
    const start = performance.now();
    await fn();
    times.push(performance.now() - start);
  }
  times.sort((a, b) => a - b);
  return times[Math.floor(times.length / 2)]; // median
}

const { sizeMib, runs } = parseArgs(process.argv.slice(2));
const { text, rows } = generate(sizeMib * 1024 * 1024);
const path = join(tmpdir(), `csv-tally-benchmark-${process.pid}.csv`);
await writeFile(path, text);
const mib = Buffer.byteLength(text) / (1024 * 1024);

try {
  const streamed = await tallyFile(path, { column: "city" });
  const naiveCounts = tallyNaive(await readFile(path, "utf8"), 2);
  const agree =
    streamed.counts.size === naiveCounts.size &&
    [...streamed.counts].every(([k, v]) => naiveCounts.get(k) === v);
  if (!agree || streamed.rows !== rows) {
    console.error("implementations disagree", {
      streamedRows: streamed.rows,
      generatedRows: rows,
    });
    process.exit(1);
  }

  console.log(
    `input: ${mib.toFixed(1)} MiB CSV, ${rows} rows, 5 columns, ` +
      `tallying "city" (${streamed.counts.size} distinct values)`,
  );
  console.log(`median of ${runs} runs each (after one warm-up run)\n`);

  const naiveMs = await timeRuns(async () => {
    tallyNaive(await readFile(path, "utf8"), 2);
  }, runs);
  const streamMs = await timeRuns(async () => {
    await tallyFile(path, { column: "city" });
  }, runs);

  const row = (name, ms) =>
    `${name.padEnd(38)} ${ms.toFixed(0).padStart(7)} ms  ` +
    `${(mib / (ms / 1000)).toFixed(0).padStart(5)} MiB/s  ` +
    `${(naiveMs / ms).toFixed(2)}x`;
  console.log(row("naive (readFile + split + regex)", naiveMs));
  console.log(row("streaming (byte state machine)", streamMs));
} finally {
  await unlink(path).catch(() => {});
}
