import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { tallyStream, topN } from "../src/tally.js";

const CLI = fileURLToPath(new URL("../src/cli.js", import.meta.url));

// Run the CLI with the given stdin. (execFile's `input` option only
// works for the synchronous variants, so spawn and write manually.)
function runCli(args, input = "") {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [CLI, ...args]);
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => (stdout += d));
    child.stderr.on("data", (d) => (stderr += d));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve({ stdout, stderr });
      else {
        const err = new Error(`CLI exited with code ${code}`);
        err.code = code;
        err.stdout = stdout;
        err.stderr = stderr;
        reject(err);
      }
    });
    child.stdin.end(input);
  });
}

// Feed text to the parser in fixed-size chunks. chunkSize 1 is the
// stress case: every multi-byte construct straddles a boundary.
async function tally(text, options, chunkSize = Infinity) {
  const buf = Buffer.from(text, "utf8");
  async function* source() {
    if (chunkSize === Infinity) {
      yield buf;
    } else {
      for (let i = 0; i < buf.length; i += chunkSize) {
        yield buf.subarray(i, i + chunkSize);
      }
    }
  }
  return tallyStream(source(), options);
}

const countsOf = (result) => Object.fromEntries(result.counts);

test("tallies a column by header name", async () => {
  const result = await tally("city,temp\nOslo,3\nBergen,5\nOslo,4\n", {
    column: "city",
  });
  assert.deepEqual(countsOf(result), { Oslo: 2, Bergen: 1 });
  assert.equal(result.rows, 3);
  assert.equal(result.missing, 0);
  assert.equal(result.columnIndex, 0);
});

test("tallies a column by index, with and without header", async () => {
  const text = "city,temp\nOslo,3\nBergen,5\nOslo,4\n";
  const withHeader = await tally(text, { column: 1 });
  assert.deepEqual(countsOf(withHeader), { 3: 1, 5: 1, 4: 1 });
  const noHeader = await tally("Oslo,3\nBergen,5\nOslo,4\n", {
    column: 0,
    header: false,
  });
  assert.deepEqual(countsOf(noHeader), { Oslo: 2, Bergen: 1 });
  assert.equal(noHeader.rows, 3);
});

test("quoted fields may contain commas", async () => {
  const text = 'name,city\n"Smith, Ann",Oslo\n"Doe, Bob",Oslo\n"Smith, Ann",Bergen\n';
  const byCity = await tally(text, { column: "city" });
  assert.deepEqual(countsOf(byCity), { Oslo: 2, Bergen: 1 });
  const byName = await tally(text, { column: "name" });
  assert.deepEqual(countsOf(byName), { "Smith, Ann": 2, "Doe, Bob": 1 });
});

test("escaped quotes inside quoted fields", async () => {
  const text = 'quote\n"she said ""hi"""\n"she said ""hi"""\nplain\n';
  const result = await tally(text, { column: "quote" });
  assert.deepEqual(countsOf(result), { 'she said "hi"': 2, plain: 1 });
});

test("quoted fields may contain newlines", async () => {
  const text = 'id,note\n1,"line one\nline two"\n2,"line one\nline two"\n3,short\n';
  const result = await tally(text, { column: "note" });
  assert.deepEqual(countsOf(result), { "line one\nline two": 2, short: 1 });
  assert.equal(result.rows, 3);
});

test("CRLF line endings", async () => {
  const result = await tally("city,temp\r\nOslo,3\r\nBergen,5\r\nOslo,4\r\n", {
    column: "city",
  });
  assert.deepEqual(countsOf(result), { Oslo: 2, Bergen: 1 });
  assert.equal(result.rows, 3);
});

test("final row without trailing newline counts", async () => {
  const result = await tally("city\nOslo\nBergen", { column: "city" });
  assert.deepEqual(countsOf(result), { Oslo: 1, Bergen: 1 });
  assert.equal(result.rows, 2);
});

test("empty lines are skipped, including before the header", async () => {
  const result = await tally("\n\ncity\nOslo\n\nBergen\n\n", { column: "city" });
  assert.deepEqual(countsOf(result), { Oslo: 1, Bergen: 1 });
  assert.equal(result.rows, 2);
});

test("empty fields are values; short rows are missing", async () => {
  const text = "a,b,c\n1,,x\n2,,\n3\n4,y\n";
  const result = await tally(text, { column: "b" });
  assert.deepEqual(countsOf(result), { "": 2, y: 1 });
  assert.equal(result.rows, 4);
  assert.equal(result.missing, 1); // the "3" row has no column b
});

test("trailing delimiter means an empty last field", async () => {
  const result = await tally("a,b\n1,\n2,\n", { column: "b" });
  assert.deepEqual(countsOf(result), { "": 2 });
  assert.equal(result.missing, 0);
});

test("missing header name is an error listing the header", async () => {
  await assert.rejects(tally("city,temp\nOslo,3\n", { column: "town" }), (err) => {
    assert.match(err.message, /column not found/);
    assert.match(err.message, /"city"/);
    return true;
  });
});

test("empty input: named column errors, indexed column tallies nothing", async () => {
  await assert.rejects(tally("", { column: "city" }), /empty input/);
  const result = await tally("", { column: 0, header: false });
  assert.deepEqual(countsOf(result), {});
  assert.equal(result.rows, 0);
});

test("header only, no data rows", async () => {
  const result = await tally("city,temp\n", { column: "city" });
  assert.deepEqual(countsOf(result), {});
  assert.equal(result.rows, 0);
});

test("unterminated quoted field is an error", async () => {
  await assert.rejects(tally('a\n"never closed\n', { column: "a" }), /unterminated/);
});

test("quotes not at field start are ordinary characters", async () => {
  const result = await tally('a\nsay "hi" there\nsay "hi" there\n', { column: "a" });
  assert.deepEqual(countsOf(result), { 'say "hi" there': 2 });
});

test("characters after a closing quote are kept (lenient)", async () => {
  const result = await tally('a\n"ab"cd\n"ab"cd\n', { column: "a" });
  assert.deepEqual(countsOf(result), { abcd: 2 });
});

test("custom delimiter", async () => {
  const result = await tally("city;temp\nOslo;3\nOslo;4\n", {
    column: "city",
    delimiter: ";",
  });
  assert.deepEqual(countsOf(result), { Oslo: 2 });
});

test("UTF-8 values decode correctly", async () => {
  const result = await tally("by\nTromsø\nTromsø\nÅlesund\n", { column: "by" });
  assert.deepEqual(countsOf(result), { "Tromsø": 2, "Ålesund": 1 });
});

test("chunk boundaries do not change the result", async () => {
  const text =
    'name,city,note\r\n"Smith, Ann",Oslo,"said ""hi""\r\nover two lines"\r\n' +
    '"Doe, Bob",Bergen,plain\r\n"Smith, Ann",Oslo,last row no newline';
  const whole = await tally(text, { column: "city" });
  assert.deepEqual(countsOf(whole), { Oslo: 2, Bergen: 1 });
  for (const size of [1, 2, 3, 7, 64]) {
    const chunked = await tally(text, { column: "city" }, size);
    assert.deepEqual(countsOf(chunked), countsOf(whole), `chunk size ${size}`);
    assert.equal(chunked.rows, whole.rows, `chunk size ${size}`);
  }
  // Also tally the quoted-heavy column itself, one byte at a time.
  const notes = await tally(text, { column: "note" }, 1);
  assert.deepEqual(countsOf(notes), {
    'said "hi"\r\nover two lines': 1,
    plain: 1,
    "last row no newline": 1,
  });
});

test("topN orders by count desc, then value asc", () => {
  const counts = new Map([
    ["b", 2],
    ["a", 2],
    ["c", 5],
    ["d", 1],
  ]);
  assert.deepEqual(topN(counts, 3), [
    ["c", 5],
    ["a", 2],
    ["b", 2],
  ]);
});

test("invalid options are rejected", async () => {
  await assert.rejects(tally("a\n1\n", {}), TypeError);
  await assert.rejects(tally("a\n1\n", { column: "a", header: false }), TypeError);
  await assert.rejects(tally("a\n1\n", { column: -1 }), TypeError);
  await assert.rejects(tally("a\n1\n", { column: 0, delimiter: ",," }), TypeError);
});

test("CLI: tallies stdin and prints top values", async () => {
  const { stdout, stderr } = await runCli(
    ["--column", "city"],
    "city\nOslo\nBergen\nOslo\n",
  );
  assert.match(stdout, /2 {2}Oslo/);
  assert.match(stdout, /1 {2}Bergen/);
  assert.match(stderr, /3 rows, 2 distinct/);
});

test("CLI: --json output", async () => {
  const { stdout } = await runCli(
    ["--column", "0", "--no-header", "--json"],
    "a\na\nb\n",
  );
  const parsed = JSON.parse(stdout);
  assert.equal(parsed.rows, 3);
  assert.deepEqual(parsed.top, [
    { value: "a", count: 2 },
    { value: "b", count: 1 },
  ]);
});

test("CLI: missing column exits 2", async () => {
  await assert.rejects(
    runCli(["--column", "town"], "city\nOslo\n"),
    (err) => err.code === 2,
  );
});
